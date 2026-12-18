//! The search for the plan under cost model 1's latency targets
//! ([`solve_within_latency_targets`]): a few stages, each a series of solves
//! with the rows of [`super::latency_bounds`].
//!
//! No result rests on the solver's tolerance:
//!
//! - Every plan a solve returns is kept with its own values, those the report
//!   gives, for every later stage ([`Search::keep`]). A stage ends with the
//!   best kept plan, so never with a worse one than is known.
//! - A plan is accepted on those values only ([`LatencyLimit::accepts`],
//!   [`Search::broken`]). The rows are a margin off them ([`MARGIN`]).
//! - A plan that is not accepted, or that a stage could still improve on, is
//!   cut off ([`cut_of`]): a row of binaries it breaks by 1. A breakpoint
//!   joins where it helps the rows count such plans better.
//! - "No plan" is not taken from a solve alone: where it decides that targets
//!   conflict, the least excess is found next, and a kept plan without one
//!   says they do not.
//!
//! The solver can lose the optimum or fail, so each optimum is solved for in several
//! ways, and "no plan" counts only when two solves say so (`Aggregator`).
//!
//! A solve that contradicts a kept plan or a cut is repeated once at a tighter
//! integer tolerance; a second contradiction, or more than
//! [`MOST_SOLVES_PER_STAGE`] solves, is an error that names the stage.

use std::collections::BTreeSet;

use asap_cost::{
    ingest_decode_cpu_core_seconds_per_second, LatencyLimit, LatencyTarget,
    ALLOWED_ABOVE_LEAST_LATENCY,
};

#[cfg(debug_assertions)]
use super::latency_bounds::LatencyValues;
use super::latency_bounds::{
    answered, coinciding_clocks, cut_of, least_query_ms, most_admitted_sum,
    over_every_readers_bound, plan_latency, readers, Cut, Excess, Goal, LatencyBoundInputs,
    LatencyModel, PlanLatency, Reader, Round, TargetLimit, MARGIN,
};

use super::{
    solve_selection, solve_selection_for, SelectionInputs, SelectionMilpError, SolvedSelection,
};

/// How exactly the least of a target's value, or of a sum of excesses, is found,
/// relative: each further digit costs about as many solves again. A sum may then
/// be as far above what was found, so that the cost does not depend on which of
/// the nearly equal least plans a solve happened to return.
const LEAST_PRECISION: f64 = 5e-4;

/// How far a solver's least value may be above the true one, relative.
const VALUE_ROUNDING: f64 = 1e-7;

/// The limit of a target no plan meets, whose least was found as `found_ms`: at
/// most [`ALLOWED_ABOVE_LEAST_LATENCY`] above its least, which may be
/// [`LEAST_PRECISION`] below that.
fn limit_above_least_ms(found_ms: f64) -> f64 {
    const { assert!(ALLOWED_ABOVE_LEAST_LATENCY > LEAST_PRECISION) };
    found_ms * (1.0 + ALLOWED_ABOVE_LEAST_LATENCY) / (1.0 + LEAST_PRECISION)
}

/// Where the rows should count a plan of `value` that is refused: `margin` above
/// the most they admit, or half way to it when it is nearer. With many plans that
/// near, each would need a cut of its own.
fn counted_above(admitted: f64, margin: f64, value: f64) -> f64 {
    match value >= admitted + margin {
        true => admitted + margin,
        false => 0.5 * (admitted + value),
    }
}

/// Why no plan is selected under latency targets.
pub(crate) enum LatencySelectionError {
    /// No plan without the latency rows either, or a solver failure.
    Milp(SelectionMilpError),
    /// No plan's rounds fit their intervals.
    RoundsDoNotFit,
    /// Every plan's ingest, precompute and decoding keep all cores busy, so
    /// no group of queries ever finishes.
    NoFreeCore,
    /// The stage named did not settle, for the reason given.
    NotSettled { stage: &'static str, why: String },
}

/// `stage` found no plan within its rows, although rounds fit and a core is
/// free: it did not settle.
fn no_plan_in(stage: &Stage<'_>) -> LatencySelectionError {
    LatencySelectionError::NotSettled {
        stage: stage.name,
        why: "no plan is within its rows".into(),
    }
}

/// The most solves of one run of a stage: past it, planning fails with an
/// error that names the stage.
const MOST_SOLVES_PER_STAGE: usize = 200;

/// A plan selected under latency targets, and how many executions were
/// left out before its solve for being over every reader's limit.
pub(crate) struct SolvedWithinTargets {
    pub(crate) solved: SolvedSelection,
    /// Read only by the debug check against the report.
    #[cfg(debug_assertions)]
    pub(crate) values: LatencyValues,
    pub(crate) pruned: usize,
}

/// One optimum to find among the plans that are accepted: every limit
/// without an excess accepts its target's value, every round fits, and each
/// sum of excesses is at most `most_excess`.
#[derive(Clone, Copy)]
struct Stage<'s> {
    name: &'static str,
    limits: &'s [TargetLimit],
    /// `(Meetable, Unmeetable)`; `None`: no bound.
    most_excess: (Option<f64>, Option<f64>),
    optimum: Optimum,
}

/// What a [`Stage`] finds the least of.
#[derive(Clone, Copy)]
enum Optimum {
    Cost,
    /// Some accepted plan is enough.
    Any,
    /// A sum of excesses, within [`LEAST_PRECISION`].
    Excess(Excess),
    /// A target's value, within [`LEAST_PRECISION`] and known to be above the
    /// limit; a value the limit accepts is enough.
    Value(LatencyTarget, LatencyLimit),
}

/// One run of a [`Stage`]: what its next solve starts from.
struct Run {
    /// [`over_every_readers_bound`] under the stage's limits.
    excluded: Vec<bool>,
    /// The cuts of plans the stage accepts, or whose sums it does not.
    cuts: Vec<Cut>,
    /// [`LatencyModel::repeats`].
    repeats: bool,
    solves: usize,
}

impl Run {
    fn new(excluded: Vec<bool>) -> Self {
        Self {
            excluded,
            cuts: Vec::new(),
            repeats: false,
            solves: 0,
        }
    }
}

/// What keeps a plan from being accepted in a stage.
enum Broken {
    Limit(TargetLimit),
    Sum(Excess, f64),
    Round(usize),
}

/// A plan some solve returned, and its values.
struct KeptPlan {
    solved: SolvedSelection,
    latency: PlanLatency,
    /// Its cost per second, less the request overhead.
    cost: f64,
}

/// The state of the search over every stage.
struct Search<'a> {
    selection: &'a SelectionInputs<'a>,
    bounds: &'a LatencyBoundInputs<'a>,
    report_lp_bound: bool,
    /// The most solves of one run of a stage.
    most_solves: usize,
    readers: Vec<Reader>,
    rounds: Vec<Round>,
    /// [`least_query_ms`].
    least_ms: Vec<f64>,
    kept: Vec<KeptPlan>,
    /// [`LatencyModel::background_breakpoints`].
    breakpoints: Vec<f64>,
    /// Each with the target and value it is for: it holds where the target
    /// has a limit that does not accept the value.
    target_cuts: Vec<(LatencyTarget, f64, Cut)>,
    round_cuts: Vec<Cut>,
    /// The targets and rounds some plan broke: only they get rows where the
    /// cost is minimized, as few bind in practice. An optimum under some of
    /// the rows that is accepted under all is the optimum under all.
    broken_targets: Vec<LatencyTarget>,
    broken_rounds: BTreeSet<usize>,
    /// The rounds that have rows in the solves for a target's least value,
    /// which leave the other queries' plans open.
    rounds_of_values: BTreeSet<usize>,
    solve_ms: u64,
    solve_count: usize,
}

impl<'a> Search<'a> {
    /// Keeps `solved` with its values: its position among the kept plans.
    fn keep(&mut self, solved: SolvedSelection) -> usize {
        self.solve_ms += solved.solve_ms;
        self.solve_count += solved.solve_count;
        let known = self.kept.iter().position(|plan| {
            plan.solved.execution_positions == solved.execution_positions
                && plan.solved.edge_positions == solved.edge_positions
                && plan.solved.answering_positions == solved.answering_positions
        });
        if let Some(known) = known {
            // The later solve's bounds and size.
            self.kept[known].solved = solved;
            return known;
        }
        {
            let latency = plan_latency(
                self.selection,
                self.bounds,
                &self.readers,
                &self.rounds,
                &solved,
            );
            self.kept.push(KeptPlan {
                cost: solved.cost_per_second_without_request_overhead,
                solved,
                latency,
            });
            self.kept.len() - 1
        }
    }

    /// What keeps kept plan `plan` from being accepted in `stage`.
    fn broken(&self, stage: &Stage<'_>, plan: usize) -> Vec<Broken> {
        let latency = &self.kept[plan].latency;
        let limits = stage
            .limits
            .iter()
            .filter(|limit| {
                limit.excess.is_none() && !limit.limit.accepts(latency.value(limit.target))
            })
            .map(|&limit| Broken::Limit(limit));
        let sums = [
            (Excess::Meetable, stage.most_excess.0),
            (Excess::Unmeetable, stage.most_excess.1),
        ]
        .into_iter()
        .filter_map(|(class, most)| {
            let sum = latency.excess_at(stage.limits, class, latency.background);
            most.filter(|&most| sum > most)
                .map(|most| Broken::Sum(class, most))
        });
        let rounds = (0..self.rounds.len())
            .filter(|&round| !latency.fits(&self.rounds, round))
            .map(Broken::Round);
        limits.chain(sums).chain(rounds).collect()
    }

    /// What `stage` finds the least of, of kept plan `plan`.
    fn score(&self, stage: &Stage<'_>, plan: usize) -> f64 {
        let KeptPlan { latency, cost, .. } = &self.kept[plan];
        match stage.optimum {
            Optimum::Cost | Optimum::Any => *cost,
            Optimum::Excess(class) => latency.excess_at(stage.limits, class, latency.background),
            Optimum::Value(target, _) => latency.value(target),
        }
    }

    /// The best of the kept plans `stage` accepts: the first of the least
    /// score, then cost. One whose queries never finish has none.
    fn best(&self, stage: &Stage<'_>) -> Option<usize> {
        (0..self.kept.len())
            .filter(|&plan| self.score(stage, plan) < f64::MAX)
            .filter(|&plan| self.broken(stage, plan).is_empty())
            .min_by(|&a, &b| {
                let score = |plan| self.score(stage, plan);
                let cost = self.kept[a].cost.total_cmp(&self.kept[b].cost);
                score(a).total_cmp(&score(b)).then(cost)
            })
    }

    /// Whether a value or sum of `score` is enough for `stage`, when no plan
    /// has less than `least`.
    fn settles(stage: &Stage<'_>, score: f64, least: f64) -> bool {
        match stage.optimum {
            Optimum::Cost => score <= least,
            Optimum::Any => true,
            // Whether the targets that can be met conflict is not a matter
            // of tolerance: some excess is the least only when none is not
            // possible.
            Optimum::Excess(Excess::Meetable) if least <= MARGIN => score == 0.0,
            Optimum::Excess(_) => score == 0.0 || score <= least + LEAST_PRECISION * (1.0 + least),
            // Near its limit, whether a target can be met is not a matter of
            // precision either: the least has to be above it.
            Optimum::Value(_, limit) => {
                limit.accepts(score)
                    || (score <= least * (1.0 + LEAST_PRECISION)
                        && !limit.accepts(least * (1.0 - VALUE_ROUNDING)))
            }
        }
    }

    /// The cut of kept plan `plan` for the values of `targets`.
    fn cut_for(&self, plan: usize, targets: impl Iterator<Item = LatencyTarget>) -> Cut {
        let (mut queries, mut reads_background) = (Vec::new(), false);
        for target in targets {
            match target {
                LatencyTarget::Query(query) => queries.push(query),
                LatencyTarget::Group(group) => {
                    let group = &self.bounds.group_latency_bounds[group];
                    queries.extend(answered(self.selection, group));
                    reads_background |= self.kept[plan].latency.depends_on_background();
                }
            }
        }
        cut_of(
            self.selection,
            self.bounds,
            &self.kept[plan].solved,
            &queries,
            reads_background,
        )
    }

    /// The cut of kept plan `plan` for its sum of excesses over the limits of
    /// `class`: for the values of the targets it exceeds. A plan cut off has at
    /// least their excesses, and no target's is less than 0, so at least the
    /// sum. The targets `plan` meets are left out, or each way to meet them
    /// would need a cut of its own.
    fn cut_for_sum(&self, stage: &Stage<'_>, plan: usize, class: Excess) -> Cut {
        let latency = &self.kept[plan].latency;
        let exceeded = stage.limits.iter().filter(|limit| {
            limit.excess == Some(class) && limit.limit.excess(latency.value(limit.target)) > 0.0
        });
        self.cut_for(plan, exceeded.map(|limit| limit.target))
    }

    /// Adds the breakpoint at which `measure` of kept plan `plan` is
    /// `threshold`, if the rows do not count it so already.
    fn add_breakpoint(
        &mut self,
        plan: usize,
        measure: impl Fn(&PlanLatency, f64) -> f64,
        threshold: f64,
    ) {
        let latency = &self.kept[plan].latency;
        let at = |background: f64| measure(latency, background);
        if let Some(breakpoint) = latency.breakpoint(&self.breakpoints, &at, threshold) {
            self.breakpoints.push(breakpoint);
            self.breakpoints.sort_by(f64::total_cmp);
            self.breakpoints.dedup();
        }
    }

    /// The optimum of `stage` among the plans it accepts; `None` when there
    /// is none, as far as the solver says.
    fn solve(&mut self, stage: &Stage<'_>) -> Result<Option<usize>, LatencySelectionError> {
        let excluded = over_every_readers_bound(
            self.selection,
            self.bounds,
            &self.readers,
            &self.least_ms,
            stage.limits,
        );
        // A query none of whose plans is within its limit: no solve needed.
        if self.readers.iter().any(|reader| {
            !reader.answering.is_empty() && reader.answering.iter().all(|&index| excluded[index])
        }) {
            return Ok(None);
        }
        let mut run = Run::new(excluded);
        let mut cut_off: BTreeSet<usize> = BTreeSet::new();
        loop {
            let best = self.best(stage);
            if let Some(best) = best {
                let score = self.score(stage, best);
                let enough = match stage.optimum {
                    Optimum::Cost => false,
                    Optimum::Any => true,
                    Optimum::Excess(_) => score == 0.0,
                    Optimum::Value(_, limit) => limit.accepts(score),
                };
                if enough {
                    return Ok(Some(best));
                }
            }
            if run.solves >= self.most_solves {
                return Err(LatencySelectionError::NotSettled {
                    stage: stage.name,
                    why: format!("{} solves did not settle it", run.solves),
                });
            }
            run.solves += 1;
            // One as good as a plan cut off may be cut off with it, and one
            // the rows do not admit bounds the cost below what they allow.
            let start = best.filter(|&best| {
                let KeptPlan {
                    solved, latency, ..
                } = &self.kept[best];
                !cut_off.contains(&best)
                    && !run.cuts.iter().any(|cut| cut.cuts_off(solved))
                    && latency.within_rows(stage.limits, stage.most_excess)
            });
            let (solved, least) = match self.solve_once(stage, &run, start) {
                Ok(solved) => solved,
                Err(SelectionMilpError::Infeasible) => {
                    // Every plan is cut off or refused. A kept one that is
                    // accepted and not cut off says otherwise.
                    match start.is_some() {
                        false => return Ok(best),
                        true if run.repeats => {
                            return Err(LatencySelectionError::NotSettled {
                                stage: stage.name,
                                why: "the solver found no plan where one is known".into(),
                            })
                        }
                        true => {
                            run.repeats = true;
                            continue;
                        }
                    }
                }
                Err(error) => return Err(LatencySelectionError::Milp(error)),
            };
            let plan = self.keep(solved);
            let broken = self.broken(stage, plan);
            if broken.is_empty() && matches!(stage.optimum, Optimum::Cost) {
                if least.is_some() {
                    return Ok(self.best(stage));
                }
                // Some plan to start from; its cost is not the least yet.
                continue;
            }
            if cut_off.contains(&plan) {
                if run.repeats {
                    return Err(LatencySelectionError::NotSettled {
                        stage: stage.name,
                        why: "the solver returned a plan that is cut off".into(),
                    });
                }
                run.repeats = true;
                continue;
            }
            cut_off.insert(plan);
            self.cut_broken(stage, plan, &broken, &mut run)?;
            if let (Some(best), Some(least)) = (self.best(stage), least) {
                if Self::settles(stage, self.score(stage, best), least) {
                    return Ok(Some(best));
                }
            }
            if broken.is_empty() {
                self.cut_accepted(stage, plan, &mut run);
            }
        }
    }

    /// Cuts off kept plan `plan` for each thing in `broken`, and lets the
    /// rows count such plans: the rows of what it breaks, and a breakpoint
    /// where its value is above what they admit.
    fn cut_broken(
        &mut self,
        stage: &Stage<'_>,
        plan: usize,
        broken: &[Broken],
        run: &mut Run,
    ) -> Result<(), LatencySelectionError> {
        for broken in broken {
            match *broken {
                Broken::Limit(limit) => {
                    let target = limit.target;
                    if !self.broken_targets.contains(&target) {
                        self.broken_targets.push(target);
                    }
                    let value = self.kept[plan].latency.value(target);
                    let cut = self.cut_for(plan, std::iter::once(target));
                    self.target_cuts.push((target, value, cut));
                    let above_rows =
                        counted_above(limit.most_admitted_ms(), MARGIN * limit.limit.ms, value);
                    self.add_breakpoint(plan, |of, at| of.value_at(target, at), above_rows);
                }
                Broken::Sum(class, most) => {
                    run.cuts.push(self.cut_for_sum(stage, plan, class));
                    let sum = |of: &PlanLatency, at| of.excess_at(stage.limits, class, at);
                    let value = sum(&self.kept[plan].latency, self.kept[plan].latency.background);
                    let above_rows =
                        counted_above(most_admitted_sum(most), MARGIN * (1.0 + most), value);
                    self.add_breakpoint(plan, sum, above_rows);
                }
                Broken::Round(round) => {
                    let queries = &self.rounds[round].queries;
                    let solved = &self.kept[plan].solved;
                    let cut = cut_of(self.selection, self.bounds, solved, queries, true);
                    self.round_cuts.push(cut);
                    if let Optimum::Value(target, _) = stage.optimum {
                        // The goal leaves the other queries' plans open:
                        // another plan of this value may fit the rounds.
                        if !self.rounds_of_values.contains(&round) {
                            self.complete(stage, plan, target, run)?;
                            let value = self.kept[plan].latency.value(target);
                            let completed = self.best(stage);
                            if completed.is_none_or(|best| self.score(stage, best) > value) {
                                self.rounds_of_values.insert(round);
                            }
                        }
                    } else {
                        self.broken_rounds.insert(round);
                    }
                }
            }
        }
        Ok(())
    }

    /// Keeps some cheap plan with at most the value of `target` that kept
    /// plan `plan` has, if there is one: one more solve of `run`.
    fn complete(
        &mut self,
        stage: &Stage<'_>,
        plan: usize,
        target: LatencyTarget,
        run: &mut Run,
    ) -> Result<(), LatencySelectionError> {
        let value = self.kept[plan].latency.value(target);
        if value == f64::MAX {
            return Ok(());
        }
        let limits = [TargetLimit {
            target,
            limit: LatencyLimit { ms: value },
            excess: None,
            relaxed: false,
        }];
        let completion = Stage {
            limits: &limits,
            optimum: Optimum::Cost,
            ..*stage
        };
        run.solves += 1;
        let execution_count = self.selection.selectable.executions().len();
        let of_completion = Run::new(vec![false; execution_count]);
        match self.solve_goal(
            &completion,
            &of_completion,
            &limits,
            &[],
            Goal::Completion,
            None,
        ) {
            Ok(completed) => {
                self.keep(completed);
                Ok(())
            }
            Err(SelectionMilpError::Infeasible) => Ok(()),
            Err(error) => Err(LatencySelectionError::Milp(error)),
        }
    }

    /// Cuts off kept plan `plan`, which `stage` accepts: only a plan of a
    /// lower value or sum is of use beside it.
    fn cut_accepted(&mut self, stage: &Stage<'_>, plan: usize, run: &mut Run) {
        let score = self.score(stage, plan);
        match stage.optimum {
            Optimum::Cost | Optimum::Any => {}
            Optimum::Excess(class) => {
                run.cuts.push(self.cut_for_sum(stage, plan, class));
                let sum = |of: &PlanLatency, at| of.excess_at(stage.limits, class, at);
                let nearly = score - 0.5 * LEAST_PRECISION * (1.0 + score);
                self.add_breakpoint(plan, sum, nearly);
            }
            Optimum::Value(target, limit) => {
                run.cuts.push(self.cut_for(plan, std::iter::once(target)));
                // Also above its limit, which it misses.
                let above_limit = 0.5 * (limit.most_accepted_ms() + score);
                let nearly = above_limit.max(score * (1.0 - 0.5 * LEAST_PRECISION));
                self.add_breakpoint(plan, |of, at| of.value_at(target, at), nearly);
            }
        }
    }

    /// One solve for `stage`: the plan, and what no plan has less of as far
    /// as the rows count it (`None` from a solve that only looks for some
    /// plan to start from).
    fn solve_once(
        &self,
        stage: &Stage<'_>,
        run: &Run,
        start: Option<usize>,
    ) -> Result<(SolvedSelection, Option<f64>), SelectionMilpError> {
        let minimizes_cost = matches!(stage.optimum, Optimum::Cost | Optimum::Any);
        // A least sum asks for the fewest background cores, so each other
        // query moves towards its own target and needs its row. An excess that
        // is neither minimized nor bounded holds nothing back, and nothing says
        // how large it gets, which its row would have to be relative to.
        let counts = |class: Excess| {
            let bound = match class {
                Excess::Meetable => stage.most_excess.0,
                Excess::Unmeetable => stage.most_excess.1,
            };
            bound.is_some() || matches!(stage.optimum, Optimum::Excess(of) if of == class)
        };
        let held: Vec<TargetLimit> = stage
            .limits
            .iter()
            .copied()
            .filter(|limit| match limit.excess {
                Some(class) => counts(class),
                None => !minimizes_cost || self.broken_targets.contains(&limit.target),
            })
            .collect();
        let rounds = match stage.optimum {
            Optimum::Value(..) => &self.rounds_of_values,
            _ => &self.broken_rounds,
        };
        let rounds: Vec<usize> = rounds.iter().copied().collect();
        let (goal, unit) = match stage.optimum {
            // The cheapest plan in two solves: a plan to start from leaves
            // out the executions dearer than it, which also keeps them from
            // scaling the other costs under the solver's tolerances.
            Optimum::Cost | Optimum::Any
                if start.is_none() && !(held.is_empty() && rounds.is_empty()) =>
            {
                (Goal::Completion, None)
            }
            Optimum::Cost | Optimum::Any => (Goal::Cost, Some(1.0)),
            Optimum::Excess(class) => {
                let goal = Goal::LeastExcess(class);
                let most = self.most_excess(stage, goal);
                (goal, Some(LatencyModel::most_in_limits(most, class)))
            }
            Optimum::Value(target, limit) => {
                let most_ms = self.best(stage).map(|best| self.score(stage, best));
                let unit_ms = LatencyModel::unit_ms(most_ms.unwrap_or(limit.ms));
                let goal = Goal::LeastValue {
                    target,
                    most_ms,
                    unit_ms,
                };
                (goal, Some(unit_ms))
            }
        };
        let solved = self.solve_goal(stage, run, &held, &rounds, goal, start)?;
        let least = unit.map(|unit| solved.optimum * unit);
        Ok((solved, least))
    }

    /// The most each sum of excesses may be in a solve of `stage` towards `goal`:
    /// the sum minimized no more than the best known plan has. The rows are
    /// relative to it ([`LatencyModel::most_in_limits`]).
    fn most_excess(&self, stage: &Stage<'_>, goal: Goal) -> (Option<f64>, Option<f64>) {
        let mut most = stage.most_excess;
        if let Goal::LeastExcess(class) = goal {
            let known = self.best(stage).map(|best| self.score(stage, best));
            if let Some(known) = known {
                let of_class = match class {
                    Excess::Meetable => &mut most.0,
                    Excess::Unmeetable => &mut most.1,
                };
                let known = known + 3.0 * MARGIN * (1.0 + known);
                *of_class = Some(of_class.map_or(known, |most| most.min(known)));
            }
        }
        most
    }

    /// One solve towards `goal` with the rows of `held` and of `rounds`, and
    /// every cut that holds under the limits of `stage`.
    fn solve_goal(
        &self,
        stage: &Stage<'_>,
        run: &Run,
        held: &[TargetLimit],
        rounds: &[usize],
        goal: Goal,
        start: Option<usize>,
    ) -> Result<SolvedSelection, SelectionMilpError> {
        let refused = |target: LatencyTarget, value: f64| {
            stage.limits.iter().any(|limit| {
                limit.target == target && limit.excess.is_none() && !limit.limit.accepts(value)
            })
        };
        let of_targets = self
            .target_cuts
            .iter()
            .filter(|(target, value, _)| refused(*target, *value))
            .map(|(_, _, cut)| cut);
        let cuts: Vec<&Cut> = of_targets
            .chain(&self.round_cuts)
            .chain(&run.cuts)
            .collect();
        let rounds: Vec<Round> = rounds.iter().map(|&r| self.rounds[r].clone()).collect();
        // Without a row it is the selection without latency bounds.
        let no_rows = held.is_empty()
            && rounds.is_empty()
            && cuts.is_empty()
            && matches!(goal, Goal::Cost)
            && start.is_none();
        let mut solved = solve_selection_for(
            self.selection,
            self.report_lp_bound && matches!(goal, Goal::Cost),
            (!no_rows).then_some(LatencyModel {
                bounds: self.bounds,
                readers: &self.readers,
                excluded: &run.excluded,
                feasible: start.map(|plan| &self.kept[plan].solved),
                background_breakpoints: &self.breakpoints,
                least_ms: &self.least_ms,
                limits: held,
                rounds: &rounds,
                most_excess: self.most_excess(stage, goal),
                cuts: &cuts,
                goal,
                repeats: run.repeats,
            }),
        )?;
        if matches!(goal, Goal::Completion) {
            // Stopped short of the optimum: not the plan's cost.
            solved.milp_optimum_per_second = None;
        }
        Ok(solved)
    }

    /// Kept plan `plan` as the result, selected under `limits`.
    fn selected(mut self, plan: usize, limits: &[TargetLimit]) -> SolvedWithinTargets {
        let pruned = over_every_readers_bound(
            self.selection,
            self.bounds,
            &self.readers,
            &self.least_ms,
            limits,
        );
        let KeptPlan {
            mut solved,
            latency,
            ..
        } = self.kept.swap_remove(plan);
        solved.solve_ms = self.solve_ms;
        solved.solve_count = self.solve_count;
        #[cfg(not(debug_assertions))]
        drop(latency);
        SolvedWithinTargets {
            solved,
            #[cfg(debug_assertions)]
            values: latency.into_values(),
            pruned: pruned.iter().filter(|&&pruned| pruned).count(),
        }
    }
}

/// Select under the workload's latency targets (each answered query's
/// `max_latency_ms`, each group bound), among the plans whose rounds fit:
///
/// 1. when some plan meets every target, the cheapest such plan;
/// 2. else each target no plan meets alone is relaxed to its least
///    achievable latency, and the cheapest plan within the limits is
///    selected;
/// 3. when no plan is within them together: the plan of the least summed
///    relative excess over the targets that can be met, then the least over
///    the relaxed ones, then the least cost. The targets that can be met
///    come first, so one that cannot never costs another: while some plan
///    meets them together, they hold.
///
/// The least latencies and the sums are over sets of targets, so the order
/// of the queries does not matter.
pub(crate) fn solve_within_latency_targets(
    selection: &SelectionInputs<'_>,
    bounds: &LatencyBoundInputs<'_>,
    report_lp_bound: bool,
) -> Result<SolvedWithinTargets, LatencySelectionError> {
    solve_in_at_most(selection, bounds, report_lp_bound, MOST_SOLVES_PER_STAGE)
}

/// [`solve_within_latency_targets`] with at most `most_solves` solves in one
/// run of a stage.
pub(super) fn solve_in_at_most(
    selection: &SelectionInputs<'_>,
    bounds: &LatencyBoundInputs<'_>,
    report_lp_bound: bool,
    most_solves: usize,
) -> Result<SolvedWithinTargets, LatencySelectionError> {
    let readers = readers(selection, bounds.cost_inputs);
    let queries = selection
        .entries
        .iter()
        .enumerate()
        .filter(|(query, _)| readers.iter().any(|reader| reader.query.0 == *query))
        .filter_map(|(query, entry)| {
            let target = LatencyTarget::Query(query);
            Some((target, entry.requirements.max_latency_ms?))
        });
    let groups = bounds
        .group_latency_bounds
        .iter()
        .enumerate()
        .filter(|(_, group)| {
            let answered = answered(selection, group);
            !answered.is_empty()
                && answered
                    .iter()
                    .all(|query| readers.iter().any(|reader| reader.query.0 == *query))
        })
        .map(|(group, bound)| (LatencyTarget::Group(group), bound.max_latency_ms));
    let targets: Vec<(LatencyTarget, LatencyLimit)> = queries
        .chain(groups)
        .map(|(target, ms)| (target, LatencyLimit { ms }))
        .collect();
    let cores = bounds.cost_inputs.data_plane_execution.cpu_cores;
    let rounds: Vec<Round> = match cores {
        Some(_) => coinciding_clocks(&readers),
        None => Vec::new(),
    };
    let decode = ingest_decode_cpu_core_seconds_per_second(bounds.data, bounds.cost_inputs);
    if cores.is_some_and(|cores| decode >= f64::from(cores)) {
        let of_group = |(target, _): &(_, _)| matches!(target, LatencyTarget::Group(_));
        if !rounds.is_empty() {
            return Err(LatencySelectionError::RoundsDoNotFit);
        }
        if targets.iter().any(of_group) {
            return Err(LatencySelectionError::NoFreeCore);
        }
    }
    let mut search = Search {
        least_ms: least_query_ms(selection, bounds.query_ms),
        selection,
        bounds,
        report_lp_bound,
        most_solves,
        readers,
        rounds,
        kept: Vec::new(),
        breakpoints: vec![decode],
        target_cuts: Vec::new(),
        round_cuts: Vec::new(),
        broken_targets: Vec::new(),
        broken_rounds: BTreeSet::new(),
        rounds_of_values: BTreeSet::new(),
        solve_ms: 0,
        solve_count: 0,
    };
    let unbounded = (None, None);
    let stated: Vec<TargetLimit> = targets
        .iter()
        .map(|&(target, limit)| TargetLimit {
            target,
            limit,
            excess: None,
            relaxed: false,
        })
        .collect();
    let every_target = Stage {
        name: "every target",
        limits: &stated,
        most_excess: unbounded,
        optimum: Optimum::Cost,
    };
    if let Some(plan) = search.solve(&every_target)? {
        return Ok(search.selected(plan, &stated));
    }
    // The cheapest plan whose rounds fit, whatever its latency: no plan
    // means the rounds do not fit (or there is no plan at all).
    let rounds_only = Stage {
        name: "rounds only",
        limits: &[],
        ..every_target
    };
    if search.solve(&rounds_only)?.is_none() {
        return Err(match solve_selection(selection) {
            Ok(_) => LatencySelectionError::RoundsDoNotFit,
            Err(error) => LatencySelectionError::Milp(error),
        });
    }
    // Per target that no plan meets, its least latency, and a limit above it
    // within which the cheapest plan counts.
    let mut relaxed = stated.clone();
    let mut unmeetable = vec![false; targets.len()];
    for (position, &(target, limit)) in targets.iter().enumerate() {
        let least = Stage {
            name: "least latency of a target",
            limits: &[],
            most_excess: unbounded,
            optimum: Optimum::Value(target, limit),
        };
        let plan = search.solve(&least)?;
        let plan = plan.ok_or_else(|| no_plan_in(&least))?;
        let value = search.kept[plan].latency.value(target);
        if limit.accepts(value) {
            continue;
        }
        unmeetable[position] = true;
        relaxed[position].limit.ms = limit_above_least_ms(value);
        relaxed[position].relaxed = true;
    }
    // A plan found since may meet every target after all; and the relaxed
    // limits may be met together.
    if search.best(&every_target).is_some() {
        if let Some(plan) = search.solve(&every_target)? {
            return Ok(search.selected(plan, &stated));
        }
    }
    let any_unmeetable = unmeetable.iter().any(|&unmeetable| unmeetable);
    let within_relaxed = Stage {
        name: "every limit, relaxed to near its least",
        limits: &relaxed,
        ..every_target
    };
    if any_unmeetable {
        if let Some(plan) = search.solve(&within_relaxed)? {
            return Ok(search.selected(plan, &relaxed));
        }
    }
    // No plan is within the limits together. The targets that can be met
    // hold while some plan meets them together; only where none does do they
    // conflict and get a summed excess too.
    let limits = |of_meetable: Option<Excess>| -> Vec<TargetLimit> {
        relaxed
            .iter()
            .zip(&unmeetable)
            .map(|(&limit, &unmeetable)| TargetLimit {
                excess: match unmeetable {
                    true => Some(Excess::Unmeetable),
                    false => of_meetable,
                },
                ..limit
            })
            .collect()
    };
    let (meetable_hold, in_conflict) = (limits(None), limits(Some(Excess::Meetable)));
    // The most a sum may be given the plan of its least.
    let most = |search: &Search<'_>, stage: &Stage<'_>, plan: usize| {
        let least = search.score(stage, plan);
        least + LEAST_PRECISION * (1.0 + least)
    };
    // The cheapest plan of the least sum over the relaxed targets, given the
    // most the other may be; `None` when no plan is accepted.
    let cheapest = |search: &mut Search<'_>,
                    of_sums: &[TargetLimit],
                    limits: &[TargetLimit],
                    most_meetable: Option<f64>| {
        let mut most_excess = (most_meetable, None);
        if any_unmeetable {
            let least = Stage {
                name: "least excess of the targets no plan meets",
                limits: of_sums,
                most_excess,
                optimum: Optimum::Excess(Excess::Unmeetable),
            };
            let Some(plan) = search.solve(&least)? else {
                return Ok(None);
            };
            most_excess.1 = Some(most(search, &least, plan));
        }
        search.solve(&Stage {
            name: "cheapest within the excesses",
            limits,
            most_excess,
            optimum: Optimum::Cost,
        })
    };
    let meetable_alone = Stage {
        name: "the targets that can be met",
        limits: &meetable_hold,
        most_excess: unbounded,
        optimum: Optimum::Any,
    };
    // The least excess over the targets some plan broke so far bounds the
    // least over all of them from below: when a plan reaches it, the excess
    // solves over all of them, the slowest, are not needed.
    let few: Vec<TargetLimit> = in_conflict
        .iter()
        .copied()
        .filter(|limit| search.broken_targets.contains(&limit.target))
        .collect();
    let subsets = [&few, &in_conflict];
    let mut subsets = subsets
        .into_iter()
        .filter(|of_sums| of_sums.len() == in_conflict.len() || !of_sums.is_empty());
    loop {
        // Once some plan meets them together they do not conflict.
        if any_unmeetable && search.solve(&meetable_alone)?.is_some() {
            if let Some(plan) = cheapest(&mut search, &meetable_hold, &meetable_hold, None)? {
                return Ok(search.selected(plan, &[]));
            }
        }
        let Some(of_sums) = subsets.next() else {
            return Err(LatencySelectionError::NotSettled {
                stage: "least excess of the targets that can be met",
                why: "no plan has the least excess found".into(),
            });
        };
        let least = Stage {
            name: "least excess of the targets that can be met",
            limits: of_sums,
            most_excess: unbounded,
            optimum: Optimum::Excess(Excess::Meetable),
        };
        let plan = search.solve(&least)?;
        let plan = plan.ok_or_else(|| no_plan_in(&least))?;
        // No excess: no conflict among these.
        if search.score(&least, plan) > 0.0 {
            let most_meetable = Some(most(&search, &least, plan));
            if let Some(plan) = cheapest(&mut search, of_sums, &in_conflict, most_meetable)? {
                return Ok(search.selected(plan, &[]));
            }
        } else if search.best(&every_target).is_some() {
            if let Some(plan) = search.solve(&every_target)? {
                return Ok(search.selected(plan, &stated));
            }
        }
    }
}
