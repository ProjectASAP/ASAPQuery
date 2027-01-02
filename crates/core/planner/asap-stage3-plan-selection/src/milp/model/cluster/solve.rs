//! One solve of the selection MILP: its rows and objective, and when it
//! stops (a 1 % gap or 10,000 nodes by default, exact on request).

use super::*;

/// The relative slack a lexicographic solve keeps on an earlier optimum.
pub(super) const LEXICOGRAPHIC_SLACK: f64 = 1e-9;

/// What one solve minimizes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Objective {
    MeanLatency,
    /// The mean latency's LP relaxation (a measurement).
    Relaxation,
    /// The quantity of one limit: peak memory and disk for the tie-breaks,
    /// each limit's own when diagnosing which limits block every plan.
    Limit(ClusterLimit),
}

/// Bounds on earlier optima (lexicographic solves): (weighted latency sum,
/// peak memory).
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Fixed {
    pub(super) weighted_latency: Option<f64>,
    pub(super) memory: Option<f64>,
}

/// One solve: what it minimizes, the earlier optima it keeps, the limits
/// it enforces and the solution it starts from.
pub(super) struct Solve<'s> {
    pub(super) objective: Objective,
    pub(super) fixed: Fixed,
    pub(super) active: &'s [ClusterLimit],
    pub(super) start: Option<&'s [f64]>,
    /// A tie-break solve: only a plan whose objective is below this, within
    /// [`TIE_BREAK_NODES`] branch-and-bound nodes.
    pub(super) improve_below: Option<f64>,
    /// A plan to pin: its selection variables fixed to 1, every other
    /// selection variable to 0; HiGHS completes the continuous ones. The
    /// pinned solve's columns are the next solve's MIP start.
    pub(super) pinned: Option<&'s FeasiblePlan>,
    pub(super) stop: Stop,
}

/// When a solve stops.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Stop {
    /// At a proved optimum.
    Exact,
    /// At a relative gap of [`STOP_RELATIVE_GAP`] or after
    /// `LatencySelectionChecks::node_limit` (10,000) branch-and-bound
    /// nodes, whichever comes first.
    GapOrNodes,
}

/// The default stop rule of the mean latency solve: a relative gap of 1 %
/// or `LatencySelectionChecks::node_limit` (10,000) branch-and-bound
/// nodes, whichever comes first (`LatencySelection::exact_solve` turns it
/// off). Limits in nodes, not seconds, so the same inputs give the same
/// plan on any host (one solver thread).
pub(super) const STOP_RELATIVE_GAP: f64 = 0.01;

/// What a solve that reached its node limit without a plan returns.
pub(super) const NO_PLAN_IN_NODES: &str = "no plan within the node limit";

/// The most branch-and-bound nodes a tie-break solve explores for a
/// smaller plan (deterministic, as the default stop rule's node limit).
pub(super) const TIE_BREAK_NODES: i32 = 500;

/// The values a solve returns.
pub(super) struct Solution {
    pub(super) selected: Vec<usize>,
    pub(super) edges: Vec<usize>,
    pub(super) answering: Vec<(QueryId, usize)>,
    pub(super) latency_ms: Vec<f64>,
    pub(super) objective: f64,
    /// The solver's lower bound on the objective, unscaled.
    pub(super) lower_bound: f64,
    /// Every column's value, the next solve's start.
    pub(super) columns: Vec<f64>,
    /// The plan's peak memory and disk, in bytes.
    pub(super) memory_bytes: f64,
    pub(super) disk_bytes: f64,
    pub(super) variable_count: usize,
    pub(super) constraint_count: usize,
    pub(super) solve_ms: u64,
}

/// The memory and disk limits a plan of `memory_bytes` and `disk_bytes` is
/// over, by more than the solver's relative tolerance (1e-9): the rows a
/// selection solved without them needs (ProjectASAP/ASAPPlanner#1460). Those rows enter the MILP
/// only then, because a bound no plan reaches (10^15 bytes for "no limit")
/// beside the model's small coefficients can keep HiGHS at the root node,
/// where neither the node limit nor a time limit stops it.
pub(super) fn memory_and_disk_limits_over(
    limits: &ClusterLimits,
    memory_bytes: f64,
    disk_bytes: f64,
) -> Vec<ClusterLimit> {
    let over = |used: f64, limit: u64| used > limit as f64 * (1.0 + 1e-9);
    let mut broken = Vec::new();
    if over(memory_bytes, limits.memory_bytes) {
        broken.push(ClusterLimit::MemoryBytes);
    }
    if over(disk_bytes, limits.disk_bytes) {
        broken.push(ClusterLimit::DiskBytes);
    }
    broken
}

/// Whether a tie-break's plan replaces the plan so far: it is at least a
/// byte smaller in the quantity minimized (`found` against `current`), and
/// its `memory_bytes` and `disk_bytes` are within the limits. A tie-break
/// solved without the memory and disk rows (ProjectASAP/ASAPPlanner#1460) holds only the weighted
/// latency (and, for disk, the memory so far), so its plan may be over a
/// limit; kept, the final pinned solve under every limit would fail.
pub(super) fn tie_break_improves(
    limits: &ClusterLimits,
    current: f64,
    found: f64,
    memory_bytes: f64,
    disk_bytes: f64,
) -> bool {
    found < current - 0.5
        && memory_and_disk_limits_over(limits, memory_bytes, disk_bytes).is_empty()
}

/// Per refresh group, its big-M: the most $f_G$ can exceed the allowed
/// lateness ($F_q$'s own lower bound), from each group's largest refresh
/// time `refresh_bound`: its own, the groups it reads in full, and the
/// groups closing at the same instant over `threads`.
pub(super) fn freshness_big_m(
    refresh_bound: &[f64],
    windows: &[RefreshWindow],
    reads: &[BTreeSet<usize>],
    threads: f64,
) -> Vec<f64> {
    (0..windows.len())
        .map(|group| {
            let mut bound = refresh_bound[group];
            for (other, waits_whole_refresh) in refresh_queue(group, windows, &reads[group]) {
                bound += if waits_whole_refresh {
                    refresh_bound[other]
                } else {
                    refresh_bound[other] / threads
                };
            }
            bound
        })
        .collect()
}

/// `costs` over the selection as one linear expression: each execution's
/// and edge's share times its variable, each cost per retained second
/// times $h_v$,
/// and per source the most raw data a selected scan keeps (a variable at
/// least each, added to `problem` with its rows), and the answer cache's
/// bound, full under every plan.
pub(super) fn quantity_expression(
    inputs: &ClusterInputs<'_>,
    costs: &ExecutionCosts,
    variables: &SelectionVariables,
    kept: &[bool],
    problem: &mut ProblemVariables,
    rows: &mut Vec<Constraint>,
) -> Expression {
    let selectable = inputs.selection.selectable;
    let answer_cache_bytes = inputs
        .selection
        .answer_cache
        .map_or(0.0, |answers| answers.max_bytes as f64);
    let mut expression = Expression::from(costs.per_kept_byte.unwrap_or(0.0) * answer_cache_bytes);
    // Per source, the most raw data a selected scan keeps.
    let mut once_per_source: BTreeMap<OncePerSource, Variable> = BTreeMap::new();
    let (terms, raw_data_rows) = selection_cost_terms(costs, variables, kept, |charge| {
        *once_per_source
            .entry(charge.clone())
            .or_insert_with(|| problem.add(variable().min(0)))
    });
    for (coefficient, variable) in terms {
        expression += coefficient * variable;
    }
    for (r, coefficient, variable) in raw_data_rows {
        rows.push(constraint!(r >= coefficient * variable));
    }
    for r in once_per_source.into_values() {
        expression += r;
    }
    for (per_unit, variable) in
        kept_result_terms(&inputs.selection, costs, &variables.x, kept, problem, rows)
    {
        expression += per_unit * variable;
    }
    for (cost_of_most_windows, share) in
        resident_window_terms(costs, selectable, &variables.y, &variables.z, problem, rows)
    {
        expression += cost_of_most_windows * share;
    }
    for (_, most, share) in store_read_terms(costs, &variables.y, &variables.z, problem, rows) {
        expression += most * share;
    }
    expression
}

/// The largest absolute coefficient of `expression`'s variables.
pub(super) fn largest_coefficient(expression: &Expression) -> f64 {
    expression
        .linear_coefficients()
        .map(|(_, coefficient)| coefficient.abs())
        .fold(0.0, f64::max)
}

/// Build the MILP with the `active` limits and solve it for `objective`,
/// with the earlier optima `fixed`.
pub(super) fn build_and_solve(
    inputs: &ClusterInputs<'_>,
    shapes: &[QueryShape],
    groups: &Groups,
    kept: &[bool],
    solve: Solve<'_>,
) -> Result<Solution, SelectionMilpError> {
    let Solve {
        objective,
        fixed,
        active,
        start,
        improve_below,
        pinned,
        stop,
    } = solve;
    let selection = &inputs.selection;
    let selectable = selection.selectable;
    let execution = &inputs.cost_inputs.data_plane_execution;
    let rules = AccuracyRules::of(selection);
    let mut problem = ProblemVariables::new();
    let SelectionModel {
        variables,
        components,
        accuracy_rows,
        selection_variable_count,
    } = selection_model(
        selection,
        kept,
        rules.as_ref(),
        &mut problem,
        &BTreeSet::new(),
    );
    // Variable counts by family, for the solver log (`log_solver`).
    let mut families: Vec<(&str, usize)> = vec![
        ("selection (x, y, z, t, h, r, a)", selection_variable_count),
        ("accuracy", problem.len()),
    ];
    let mut rows: Vec<Constraint> = Vec::new();
    // The quantities' expressions.
    let memory = quantity_expression(
        inputs,
        inputs.memory,
        &variables,
        kept,
        &mut problem,
        &mut rows,
    );
    let disk = quantity_expression(
        inputs,
        inputs.disk,
        &variables,
        kept,
        &mut problem,
        &mut rows,
    );
    let cpu = quantity_expression(
        inputs,
        inputs.cpu,
        &variables,
        kept,
        &mut problem,
        &mut rows,
    );
    families.push(("quantities (raw data per source)", problem.len()));
    let quantity_rows = rows.len();
    // Refresh groups: each one's refresh wall time per window, P_G.
    let wait_per_run = inputs
        .cost_inputs
        .measured_operation_costs
        .refresh_io_wait
        .ns_per_refresh
        * 1e-6;
    let mut refresh: Vec<Expression> = Vec::new();
    let mut refresh_bound: Vec<f64> = Vec::new();
    for members in &groups.executions {
        let mut expression = Expression::default();
        let mut bound = 0.0;
        for &index in members {
            if kept[index] {
                let p = share_at_largest_retention_or_zero(inputs.refresh_ms, index);
                expression += p * variables.x[index];
                bound += p.max(0.0);
            }
        }
        for (&position, &y) in &variables.y {
            if members.contains(&selectable.edges()[position].consumer) {
                let p = inputs.refresh_ms.per_edge[position].unwrap_or(0.0);
                expression += p * y;
                bound += p.max(0.0);
            }
        }
        if wait_per_run > 0.0 {
            let any = problem.add(variable().binary());
            for &index in members {
                rows.push(constraint!(any >= variables.x[index]));
            }
            expression += wait_per_run * any;
            bound += wait_per_run;
        }
        refresh.push(expression);
        refresh_bound.push(bound);
    }
    let threads = f64::from(execution.precompute_threads);
    let lateness = execution.allowed_lateness_ms as f64;
    // f_G = lateness + Q_G + P_G. Q_G waits for each group G reads in
    // the plan in full, and for each other group closing at the same
    // instant over the threads, as `plan_cost` does: per group G may read,
    // a wait q ≥ P_other − M (1 − read), read ≥ each edge between them,
    // and q ≥ P_other / threads when the two close together.
    let mut freshness: Vec<Expression> = Vec::new();
    for group in 0..groups.windows.len() {
        let mut expression = Expression::from(lateness) + refresh[group].clone();
        for (other, may_read) in refresh_queue(group, &groups.windows, &groups.reads[group]) {
            if !may_read {
                expression += refresh[other].clone() * (1.0 / threads);
                continue;
            }
            let read = problem.add(variable().min(0).max(1));
            let wait = problem.add(variable().min(0));
            let edges = groups.read_edges.get(&(group, other)).into_iter().flatten();
            for y in edges.filter_map(|position| variables.y.get(position)) {
                rows.push(constraint!(read >= *y));
            }
            rows.push(constraint!(
                wait >= refresh[other].clone() - refresh_bound[other] * (1 - read)
            ));
            if close_together(groups.windows[group], groups.windows[other]) {
                rows.push(constraint!(
                    wait >= refresh[other].clone() * (1.0 / threads)
                ));
            }
            expression += wait;
        }
        freshness.push(expression);
    }
    families.push(("refresh groups", problem.len()));
    let big_m = freshness_big_m(&refresh_bound, &groups.windows, &groups.reads, threads);
    // Per query: reads a, edge reads w, freshness F, latency L.
    let mut latencies: Vec<Variable> = Vec::new();
    for shape in shapes {
        // Reads only of the executions kept: the others are fixed at 0.
        let reads: BTreeMap<usize, Variable> = shape
            .reach
            .iter()
            .filter(|&&index| kept[index])
            .map(|&index| (index, problem.add(variable().min(0).max(1))))
            .collect();
        for &index in &shape.answering {
            if let (Some(&z), Some(&read)) =
                (variables.z.get(&(shape.query, index)), reads.get(&index))
            {
                rows.push(constraint!(read >= z));
            }
        }
        // A query-time execution not kept across evaluations adds its work
        // once per round of the request's steps over the query threads.
        let runs = |index: usize| match once_per_request(inputs, index) {
            true => 1.0,
            false => shape.step_rounds,
        };
        let fresh = problem.add(variable().min(lateness));
        let latency = problem.add(variable().min(0));
        let mut execution_ms = Expression::from(shape.request_ms);
        // Reads as a flow (T9): what the query reads of a consumer flows
        // into exactly one selected producer per input, `Σ read = a_c` over
        // the input's edges with `read ≤ y`, and a producer is read at
        // least as much as any edge into it, so a fractional read is
        // carried down the sub-DAG.
        let mut flows: BTreeMap<(usize, usize), Expression> = BTreeMap::new();
        for &position in &shape.edges {
            let Some(&y) = variables.y.get(&position) else {
                continue;
            };
            let edge = selectable.edges()[position];
            let (Some(_), Some(&producer)) = (reads.get(&edge.consumer), reads.get(&edge.producer))
            else {
                continue;
            };
            let read = problem.add(variable().min(0).max(1));
            rows.push(constraint!(read <= y));
            rows.push(constraint!(producer >= read));
            let input = inputs
                .selection
                .physical
                .edge(edge.edge)
                .input_index_of_consumer;
            *flows.entry((edge.consumer, input)).or_default() += read;
            let d = inputs.query_ms.per_edge[position].unwrap_or(0.0) * runs(edge.consumer);
            execution_ms += d * read;
        }
        for ((consumer, _), flow) in flows {
            rows.push(constraint!(flow == reads[&consumer]));
        }
        // Valid freshness cuts without the big-M (T10): a query waits at
        // least for the refresh of the executions of one group it reads.
        let mut read_refresh_of_group: BTreeMap<usize, Expression> = BTreeMap::new();
        for (&index, &read) in &reads {
            if let (Some(&group), true) =
                (groups.of_execution.get(&index), at_ingestion(inputs, index))
            {
                *read_refresh_of_group.entry(group).or_default() +=
                    share_at_largest_retention_or_zero(inputs.refresh_ms, index).max(0.0) * read;
            }
        }
        for (_, refresh) in read_refresh_of_group {
            rows.push(constraint!(fresh >= lateness + refresh));
        }
        // Reads along each path of the query's plan (exact): the plan's
        // sub-DAG of the query unfolded into a tree of occurrences, each
        // reading one execution in a plan; see `path_reads`.
        if inputs.cost_inputs.latency_selection_checks.path_reads {
            path_reads(
                inputs,
                shape,
                &reads,
                &variables,
                PathReadRows {
                    groups,
                    freshness: &freshness,
                    big_m: &big_m,
                    fresh,
                    lateness,
                    wait_per_run,
                },
                &mut problem,
                &mut rows,
            );
        }
        for (&index, &read) in &reads {
            if !kept[index] {
                continue;
            }
            match groups.of_execution.get(&index) {
                Some(&group) if at_ingestion(inputs, index) => {
                    rows.push(constraint!(
                        fresh >= freshness[group].clone() - big_m[group] * (1 - read)
                    ));
                    // Valid without the big-M: reading the execution waits
                    // at least for its own refresh ($f_G \ge a + p_e x_e$
                    // and a read execution is selected), which keeps the
                    // LP bound off zero.
                    let own = share_at_largest_retention_or_zero(inputs.refresh_ms, index).max(0.0)
                        + wait_per_run;
                    rows.push(constraint!(fresh >= lateness + own * read));
                }
                _ => {
                    execution_ms += share_at_largest_retention_or_zero(inputs.query_ms, index)
                        * runs(index)
                        * read
                }
            }
        }
        // At least the deployment's least request latency: the solve
        // minimizes latency, so `executed` meets the larger of the two.
        let floor_ms = execution.request_latency_floor_ms;
        if floor_ms > 0.0 {
            let executed = problem.add(variable().min(floor_ms));
            rows.push(constraint!(executed >= execution_ms));
            rows.push(constraint!(latency == fresh + executed));
        } else {
            rows.push(constraint!(latency == fresh + execution_ms));
        }
        if let Some(bound) = shape.max_latency_ms {
            if active.contains(&ClusterLimit::QueryLatencyMs {
                query: shape.query.0,
            }) {
                rows.push(constraint!(latency <= bound));
            }
        }
        latencies.push(latency);
    }
    // Each group's summed latency within its bound.
    for (group, bound) in inputs.group_latency_bounds.iter().enumerate() {
        if active.contains(&ClusterLimit::GroupLatencyMs { group }) {
            let summed = group_latency(shapes, &latencies, &bound.query_indices);
            rows.push(constraint!(summed <= bound.max_latency_ms));
        }
    }
    families.push(("latency (reads, edge reads, F, L)", problem.len()));
    let latency_rows = rows.len();
    // The cluster's limits.
    let limits = inputs.limits;
    if active.contains(&ClusterLimit::MemoryBytes) {
        rows.push(constraint!(memory.clone() <= limits.memory_bytes as f64));
    }
    if active.contains(&ClusterLimit::DiskBytes) {
        rows.push(constraint!(disk.clone() <= limits.disk_bytes as f64));
    }
    // CPU: the plan's, the requests' and the decode of arriving samples.
    let fixed_cores: f64 = shapes
        .iter()
        .map(|shape| {
            let requests_per_second =
                requests_per_second(selection.entries.get(shape.query.0), inputs.cost_inputs)
                    .unwrap_or(0.0);
            shape.request_cpu_ms * requests_per_second / 1_000.0
        })
        .sum::<f64>()
        + asap_cost::ingest_decode_cpu_core_seconds_per_second(inputs.data, inputs.cost_inputs);
    let cpu = cpu + fixed_cores;
    if let (Some(cores), true) = (limits.cpu_cores, active.contains(&ClusterLimit::CpuCores)) {
        rows.push(constraint!(cpu.clone() <= f64::from(cores)));
    }
    let mut load = Expression::default();
    for (group, window) in groups.windows.iter().enumerate() {
        load += refresh[group].clone() * (1.0 / (window.width_ms as f64 * threads));
    }
    if active.contains(&ClusterLimit::PrecomputeLoad) {
        rows.push(constraint!(
            load.clone() <= execution.max_thread_utilization
        ));
    }
    let weighted: Expression = shapes
        .iter()
        .zip(&latencies)
        .map(|(shape, &latency)| shape.weight * latency)
        .sum();
    if let Some(best) = fixed.weighted_latency {
        rows.push(constraint!(
            weighted.clone() <= best * (1.0 + LEXICOGRAPHIC_SLACK) + LEXICOGRAPHIC_SLACK
        ));
    }
    if let Some(best) = fixed.memory {
        rows.push(constraint!(
            memory.clone() <= best * (1.0 + LEXICOGRAPHIC_SLACK) + 1.0
        ));
    }
    if let Some(plan) = pinned {
        let pin = |variable: Variable, chosen: bool| {
            constraint!(variable == if chosen { 1.0 } else { 0.0 })
        };
        for (index, &x) in variables.x.iter().enumerate() {
            rows.push(pin(x, plan.executions.contains(&index)));
        }
        for (&position, &y) in &variables.y {
            rows.push(pin(y, plan.edges.contains(&position)));
        }
        for (&(query, index), &z) in &variables.z {
            rows.push(pin(z, plan.answering.contains(&(query, index))));
        }
    }
    let goal: Expression = match objective {
        Objective::MeanLatency | Objective::Relaxation => weighted,
        Objective::Limit(ClusterLimit::MemoryBytes) => memory.clone(),
        Objective::Limit(ClusterLimit::DiskBytes) => disk.clone(),
        Objective::Limit(ClusterLimit::CpuCores) => cpu,
        Objective::Limit(ClusterLimit::PrecomputeLoad) => load,
        Objective::Limit(ClusterLimit::QueryLatencyMs { query }) => shapes
            .iter()
            .position(|shape| shape.query.0 == query)
            .map_or_else(Expression::default, |at| Expression::from(latencies[at])),
        Objective::Limit(ClusterLimit::GroupLatencyMs { group }) => group_latency(
            shapes,
            &latencies,
            &inputs.group_latency_bounds[group].query_indices,
        ),
    };
    let scale = objective_scale(largest_coefficient(&goal));
    let accuracy_count = accuracy_rows.len();
    let rows_total = rows.len();
    let constraints: Vec<Constraint> = [
        structure_constraints(selection, &variables, &components),
        accuracy_rows,
        rows,
    ]
    .into_iter()
    .flatten()
    .collect();
    let variable_count = problem.len();
    let column_of = column_of(&problem);
    let constraint_count = constraints.len();
    let goal_scaled = goal.clone() * scale;
    let builder = problem
        .minimise(goal_scaled)
        .using(highs)
        .with_all(constraints);
    let mut model = builder
        .try_into_inner()
        .map_err(|error| SelectionMilpError::Solver(error.to_string()))?;
    let log = inputs.cost_inputs.latency_selection_checks.log_solver;
    super::super::set_selection_solve_options(
        &mut model,
        match stop {
            Stop::Exact => 0.0,
            Stop::GapOrNodes => STOP_RELATIVE_GAP,
        },
        log,
        objective == Objective::Relaxation,
    );
    if stop == Stop::GapOrNodes {
        model.set_option(
            "mip_max_nodes",
            inputs.cost_inputs.latency_selection_checks.node_limit,
        );
    }
    if log {
        let mut previous = 0;
        let counts: Vec<String> = families
            .iter()
            .map(|&(name, total)| {
                let count = total - previous;
                previous = total;
                format!("{name} {count}")
            })
            .collect();
        eprintln!(
            "cluster MILP {objective:?}: variables: {}; rows: structure {}, accuracy {}, quantities {}, latency {}, limits and fixed {}",
            counts.join(", "),
            constraint_count - rows_total - accuracy_count,
            accuracy_count,
            quantity_rows,
            latency_rows - quantity_rows,
            rows_total - latency_rows,
        );
    }
    if let Some(below) = improve_below {
        model.set_option("mip_max_nodes", TIE_BREAK_NODES);
        model.set_option("objective_bound", below * scale);
    }
    if let Some(start) = start.filter(|start| start.len() == variable_count) {
        // The variables are built in the same order every solve, so a
        // column is the same variable in each; a start HiGHS refuses is
        // dropped, which only costs time.
        let _ = model.try_set_solution(Some(start), None, None, None);
    }
    let started = Instant::now();
    let solved = model
        .try_solve()
        .map_err(|status| SelectionMilpError::Solver(format!("{status:?}")))?;
    let solve_ms = started.elapsed().as_millis() as u64;
    use highs::HighsModelStatus;
    let columns: Vec<f64> = match solution_columns(&solved, variable_count) {
        Ok(columns) => columns,
        Err(HighsModelStatus::Infeasible | HighsModelStatus::UnboundedOrInfeasible) => {
            return Err(SelectionMilpError::Infeasible)
        }
        Err(HighsModelStatus::ReachedSolutionLimit) if improve_below.is_none() => {
            return Err(SelectionMilpError::Solver(NO_PLAN_IN_NODES.to_string()))
        }
        Err(other) => return Err(SelectionMilpError::Solver(format!("{other:?}"))),
    };
    // The lower bound HiGHS proved, unscaled; at a proved optimum (or an
    // empty model, or the LP relaxation) the objective itself.
    let proved_optimal = stop == Stop::Exact
        || objective == Objective::Relaxation
        || solved.status() == HighsModelStatus::ModelEmpty;
    let dual_bound = (!proved_optimal)
        .then(|| solved.double_info_value(c"mip_dual_bound").ok())
        .flatten()
        .filter(|bound| bound.is_finite())
        // HiGHS's objective has no constant term.
        .map(|bound| bound / scale + goal.constant());
    let value = |variable: Variable| columns.get(column_of[&variable]).copied().unwrap_or(0.0);
    let chosen = |variable: Variable| value(variable) > 0.5;
    let (selected, edges) = selected_executions_and_edges(&variables, chosen);
    // The LP relaxation answers fractionally: no plan to read off.
    let answering: Vec<(QueryId, usize)> = match objective {
        Objective::Relaxation => Vec::new(),
        _ => answering_executions(selectable, &variables, chosen),
    };
    let evaluate = |expression: &Expression| {
        expression
            .linear_coefficients()
            .map(|(variable, coefficient)| coefficient * value(variable))
            .sum::<f64>()
            + expression.constant()
    };
    let memory_bytes = evaluate(&memory);
    let disk_bytes = evaluate(&disk);
    let objective_value = (&goal)
        .linear_coefficients()
        .map(|(variable, coefficient)| coefficient * value(variable))
        .sum::<f64>()
        + goal.constant();
    Ok(Solution {
        selected,
        edges,
        answering,
        latency_ms: latencies.iter().map(|&latency| value(latency)).collect(),
        objective: objective_value,
        // Not proved optimal and no finite bound from HiGHS (a solve
        // stopped before its root finished): only 0, as every objective
        // here (a latency, memory or disk) is at least 0.
        lower_bound: match (proved_optimal, dual_bound) {
            (true, _) => objective_value,
            (false, Some(bound)) => bound.min(objective_value),
            (false, None) => 0.0,
        },
        memory_bytes,
        disk_bytes,
        columns,
        variable_count,
        constraint_count,
        solve_ms,
    })
}

/// The summed latency of the queries at `query_indices` (workload
/// positions): their latency variables, by their shapes' queries.
fn group_latency(
    shapes: &[QueryShape],
    latencies: &[Variable],
    query_indices: &[usize],
) -> Expression {
    shapes
        .iter()
        .zip(latencies)
        .filter(|(shape, _)| query_indices.contains(&shape.query.0))
        .map(|(_, &latency)| Expression::from(latency))
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_cost::close_together;

    fn window(width_ms: u64, phase_ms: u64) -> RefreshWindow {
        RefreshWindow { width_ms, phase_ms }
    }

    /// ProjectASAP/ASAPPlanner#1460 review: a tie-break's plan replaces the plan so far only when
    /// it is at least a byte smaller in the quantity minimized and within
    /// the memory and disk limits. Solved without those rows (the plan so far
    /// was within them), a memory tie-break holds only the weighted latency,
    /// so it can return a plan with less memory and more disk than the limit:
    /// kept, the final pinned solve under every limit is infeasible. A rule
    /// that checks only the improvement fails here.
    #[test]
    fn a_tie_break_is_kept_only_within_the_memory_and_disk_limits() {
        use asap_cost::ClusterObjective;
        let limits = ClusterLimits {
            memory_bytes: 20_000_000,
            disk_bytes: 14_400_000,
            cpu_cores: None,
            objective: ClusterObjective::LowestMeanLatency,
        };
        // Less memory, disk within the limit: kept.
        assert!(tie_break_improves(
            &limits,
            19_280_064.0,
            80_128.0,
            80_128.0,
            9_600_000.0
        ));
        // Less memory, disk over the limit: not kept.
        assert!(!tie_break_improves(
            &limits,
            19_280_064.0,
            80_128.0,
            80_128.0,
            19_200_000.0
        ));
        // Not a byte smaller: not kept.
        assert!(!tie_break_improves(
            &limits, 80_128.0, 80_127.8, 80_127.8, 0.0
        ));
        // A disk tie-break's plan over the memory limit: not kept.
        assert!(!tie_break_improves(
            &limits,
            9_600_000.0,
            0.0,
            30_000_000.0,
            0.0
        ));
    }

    /// ProjectASAP/ASAPPlanner#1460: a selection solved without memory and disk rows needs the
    /// rows of exactly the limits its plan is over: none at or under both
    /// limits (to 1e-9 relative, the solver's tolerance), memory or disk or
    /// both when over them. A wrong rule adds rows no plan reaches, whose
    /// bound of 10^15 bytes can keep HiGHS at the root node, or leaves out a
    /// row a plan breaks.
    #[test]
    fn memory_and_disk_rows_only_for_the_limits_a_plan_is_over() {
        use asap_cost::ClusterObjective;
        let limits = ClusterLimits {
            memory_bytes: 1_000,
            disk_bytes: 1_000_000_000_000_000,
            cpu_cores: Some(16),
            objective: ClusterObjective::LowestMeanLatency,
        };
        assert!(memory_and_disk_limits_over(&limits, 1_000.0, 0.0).is_empty());
        assert!(memory_and_disk_limits_over(&limits, 1_000.000_000_5, 5e14).is_empty());
        assert_eq!(
            memory_and_disk_limits_over(&limits, 1_001.0, 0.0),
            [ClusterLimit::MemoryBytes]
        );
        assert_eq!(
            memory_and_disk_limits_over(&limits, 2_000.0, 2e15),
            [ClusterLimit::MemoryBytes, ClusterLimit::DiskBytes]
        );
        assert_eq!(
            memory_and_disk_limits_over(&limits, 0.0, 2e15),
            [ClusterLimit::DiskBytes]
        );
    }

    /// §6.4: windows of 60 s and 300 s at phase 0 close together (every
    /// 300 s); two 60 s windows at phases 0 and 30 s never do; 20 s at 5 s
    /// and 30 s at 15 s do (both close at 45 s).
    #[test]
    fn coinciding_refresh_groups() {
        assert!(close_together(window(60_000, 0), window(300_000, 0)));
        assert!(!close_together(window(60_000, 0), window(60_000, 30_000)));
        assert!(close_together(
            window(20_000, 5_000),
            window(30_000, 15_000)
        ));
    }

    /// §6.4: each group's big-M bounds what $f_G$ can exceed the lateness
    /// by, for every selection of the groups' members: three groups (two
    /// closing together, one read by the first), members of refresh times
    /// 1–4 ms, two precompute threads, every subset of members enumerated.
    #[test]
    fn big_m_bounds_the_freshness_of_every_selection() {
        let windows = [window(10_000, 0), window(20_000, 0), window(10_000, 5_000)];
        let members: [&[f64]; 3] = [&[1.0, 2.0], &[3.0], &[4.0, 1.5]];
        let reads = [BTreeSet::from([2]), BTreeSet::new(), BTreeSet::new()];
        let threads = 2.0;
        let bounds: Vec<f64> = members.iter().map(|m| m.iter().sum()).collect();
        let big_m = freshness_big_m(&bounds, &windows, &reads, threads);
        let all: Vec<(usize, f64)> = members
            .iter()
            .enumerate()
            .flat_map(|(group, m)| m.iter().map(move |&p| (group, p)))
            .collect();
        for selection in 0u32..(1 << all.len()) {
            let refresh: Vec<f64> = (0..3)
                .map(|group| {
                    all.iter()
                        .enumerate()
                        .filter(|&(bit, &(g, _))| g == group && selection & (1 << bit) != 0)
                        .map(|(_, &(_, p))| p)
                        .sum()
                })
                .collect();
            for group in 0..3 {
                let mut freshness = refresh[group];
                for other in 0..3 {
                    if other == group {
                        continue;
                    }
                    if reads[group].contains(&other) {
                        freshness += refresh[other];
                    } else if close_together(windows[group], windows[other]) {
                        freshness += refresh[other] / threads;
                    }
                }
                assert!(
                    freshness <= big_m[group] + 1e-12,
                    "group {group}, selection {selection:b}: {freshness} > {}",
                    big_m[group]
                );
            }
        }
    }
}
