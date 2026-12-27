//! Planning a SIL intent ([`plan_intents`]): lower each intent's queries
//! with their free variables in the IR ([`lower_intents_with_free_variables`]: each free variable a
//! semi- or anti-join with its free variable relation, sized by the planner's own
//! estimate of its binder's result rows), plan that workload, and say how
//! a data plane runs the plan round by round ([`IntentRound`]) and binds
//! its free variables (`InstallablePlan::free_variables`).

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use asap_frontend_promql::{lower_promql_query_workload, PromqlError};
use asap_frontend_sil::{ExclusiveChoice, Intent, IntentGroupLatencyBound, IntentQuery, SilError};
use asap_frontend_sql::lower_sql;
use asap_types::accuracy::AccuracyTarget;
use asap_types::ir::operator::AggIntent;
use asap_types::ir::{
    FreeVariableId, NonASAPOp, Operator, OperatorNode, QueryRoot, ScalarExpr, Slot,
};
use asap_types::plan::physical_asap_dag::PhysicalASAPDAG;
use asap_types::stages::FreeVariableServing;
use asap_types::workload::parsed_workload::ParsedWorkload;
use asap_types::workload::{bounds::source_name, AssumedDataFact, DataFactAssumption};
use asap_types::workload::{
    DataWorkload, FreeVariableDomain, FreeVariableSource, PlanningWorkload, Predictability, Query,
    QueryLanguage, QueryRequirements, QueryWorkload, QueryWorkloadEntry, RepeatedDemand,
    RepeatingEntry, RepetitionInterval, SqlDialect, TimestampMs,
};
use serde::{Deserialize, Serialize};

use asap_cost::LatencyTarget;

use crate::installable::{installable_with_report, plan_parsed};

mod free_variables;
use crate::{
    InstallablePlan, LoweringError, PlanError, PlanningModels, SelectedPlanReport, SqlCatalog,
};
pub use free_variables::{lower_intents_with_free_variables, IntentsWithFreeVariables};

/// How much of the intent the planner sees at once (the "value of the
/// intent" comparison): which queries are planned together, and which
/// candidates may compute a part that reads a free variable
/// ([`FreeVariableServing`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntentPlanningMode {
    /// Each query planned alone: no state shared across queries; a part
    /// that reads a free variable runs over the bound rows at query time
    /// (`FreeVariableServing::QueryTimeOnly`).
    QueryAtATime,
    /// The queries planned together (sharing allowed), but a part that
    /// reads a free variable runs over the bound rows at query time
    /// (`FreeVariableServing::QueryTimeOnly`): no state kept for every value a free variable
    /// may take.
    IntentOnDemandFreeVariables,
    /// The queries planned together, and a part that reads a free variable may also
    /// read a state kept without the free variable, selected by the bound rows at
    /// query time (key selection, per-binding readouts;
    /// `FreeVariableServing::StaticStates`), when cheaper.
    #[default]
    IntentFull,
}

impl IntentPlanningMode {
    /// Which candidates may compute a part that reads a free variable in this mode.
    fn free_variable_serving(self) -> FreeVariableServing {
        match self {
            IntentPlanningMode::QueryAtATime | IntentPlanningMode::IntentOnDemandFreeVariables => {
                FreeVariableServing::QueryTimeOnly
            }
            IntentPlanningMode::IntentFull => FreeVariableServing::StaticStates,
        }
    }
}

/// The planning inputs of an intent besides its text.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct IntentPlanningOptions {
    /// Default [`IntentPlanningMode::IntentFull`].
    pub mode: IntentPlanningMode,
    /// Trigger rates replacing the text's `WITH RATE`, by query id (a
    /// sensitivity sweep); each in (0, 1], for a query reading a variable.
    pub trigger_rate_overrides: BTreeMap<String, f64>,
}

/// The planned intent: the plan and how to run it in rounds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntentPlan {
    pub planning_mode: IntentPlanningMode,
    /// The selected plan, as `plan_installable` returns it, with its
    /// installed free variables.
    pub plan: InstallablePlan,
    /// One per clock of each intent (its queries on one interval), in
    /// program order, an intent's clocks in the order of their first query.
    pub intent_rounds: Vec<IntentRound>,
    /// Per group latency bound of the planned workload
    /// (`QueryWorkload::group_latency_bounds`, the index of
    /// `LatencyTarget::Group`), its queries by workload index.
    pub group_query_indices: Vec<Vec<usize>>,
}

impl IntentPlan {
    /// What the intent calls latency target `target`: a query's own id
    /// (`q3`), a group's `GROUP (q1, q2)`. `None` for a target the plan does
    /// not have.
    pub fn latency_target_name(&self, target: LatencyTarget) -> Option<String> {
        let id_of = |index: usize| query_id_at(&self.intent_rounds, index);
        match target {
            LatencyTarget::Query(query) => id_of(query).map(str::to_string),
            LatencyTarget::Group(group) => {
                let ids = self.group_query_indices.get(group)?.iter();
                let ids: Option<Vec<&str>> = ids.map(|&query| id_of(query)).collect();
                Some(format!("GROUP ({})", ids?.join(", ")))
            }
        }
    }
}

/// The id of the query at workload index `index` of `rounds`.
fn query_id_at(rounds: &[IntentRound], index: usize) -> Option<&str> {
    rounds
        .iter()
        .flat_map(|round| &round.queries)
        .find(|query| query.query_index == index)
        .map(|query| query.query_id.as_str())
}

/// One clock of an intent: every `round_interval_ms`, its queries on that
/// interval in order (each query reading no variable with this `EVERY`, and
/// every query that depends on them). A data plane runs one round loop per clock.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntentRound {
    pub intent_name: String,
    /// Time between rounds, ms; rounds start at multiples of it.
    pub round_interval_ms: u64,
    /// In the order a round runs them.
    pub queries: Vec<IntentRoundQuery>,
    /// The intent's group latency bounds over these queries (a group is
    /// on one clock).
    pub group_latency_bounds: Vec<IntentGroupLatencyBound>,
}

/// One query of a round. Its plan root is `plan.dag.roots[query_index]`;
/// a round skips it when a free variable it reads, bound by an upstream query
/// (`plan.free_variables[..].bound_by`), has no rows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntentRoundQuery {
    pub query_id: String,
    /// Its position in `plan.query_texts` and `plan.dag.roots`.
    pub query_index: usize,
    /// The variable each result column binds; `None` for `_`.
    pub output_variables: Vec<Option<String>>,
    /// The free variables its root reads, each an entry of `plan.free_variables`.
    pub free_variables: Vec<FreeVariableId>,
    pub accuracy: AccuracyTarget,
    pub max_latency_ms: Option<f64>,
    /// The weighted choice it is one alternative of (`q1#0` of `q1`'s
    /// `{count: 0.4, approx_distinct: 0.6}`), with the chance it is the
    /// one asked in a round; `None` for a query without a choice. A round
    /// issues at most one alternative of a choice (the one the user asks).
    /// The plan was costed with this query requested at that chance (times
    /// its trigger rate and its upstreams' fraction), its choice's
    /// alternatives exclusive (`RepeatedDemand::FixedIntervalAt::exclusive_choice`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclusive_choice: Option<ExclusiveChoice>,
}

/// Why an intent cannot be planned.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum IntentError {
    /// Bad input: the text.
    #[error(transparent)]
    Sil(#[from] SilError),
    /// Bad input: a query does not lower.
    #[error("query {query_id}: {source}")]
    Lowering {
        query_id: String,
        source: LoweringError,
    },
    /// Bad input: the planner cannot bound `$variable`'s rows: neither its
    /// binder's rows nor its column's distinct values are bounded by the
    /// data facts. `KEYS ~n` is an estimate and bounds nothing.
    #[error("the most rows of ${variable} are unknown: declare the distinct values of its binder's column or of its keys")]
    BindingSizeUnknown { variable: String },
    /// Bad input: a comparison reads a variable that may hold several values.
    #[error("query {query_id} compares with ${variable}, which may hold {values} values")]
    ScalarFreeVariableNeedsOneRow {
        query_id: String,
        variable: String,
        values: u64,
    },
    /// Unsupported: a free variable where no semi- or anti-join can stand for it
    /// (under `OR` or `NOT`, outside a `WHERE` or `HAVING` conjunct), or of
    /// a type its comparison cannot take.
    #[error("query {query_id}: {reason}")]
    UnsupportedFreeVariableShape { query_id: String, reason: String },
    /// Bad input: a rate override outside (0, 1] or for an unknown query.
    #[error("trigger rate override: {0}")]
    InvalidRateOverride(String),
    /// Planning failed.
    #[error(transparent)]
    Plan(#[from] PlanError),
    /// Unsupported: no one column of the plan's result can be shown to hold
    /// the binder's select item (an unnamed item in a select list of more
    /// than one, or a name found in no column or in several). Never bound
    /// by select position.
    #[error("query {query_id}: no result column binds ${variable}; name it with AS")]
    BindingColumnNotFound { query_id: String, variable: String },
    /// Bad input: the round interval does not fit the workload's interval
    /// type (ms in a `u32`).
    #[error("query {query_id}: an interval of {round_interval_ms} ms is too long")]
    IntervalTooLong {
        query_id: String,
        round_interval_ms: u64,
    },
    /// Unsupported: a query-at-a-time plan of a standalone scalar query.
    #[error(
        "query {query_id} is a standalone scalar query, which a query-at-a-time plan cannot hold"
    )]
    ScalarQueryAtATime { query_id: String },
    /// Unsupported: a program whose queries are not all of one language
    /// (SQL or PromQL): it plans as one workload of one language. Names the
    /// first query of a language other than the first query's.
    #[error("query {query_id} is not in the language of the program's first query; a program plans one language")]
    MixedQueryLanguages { query_id: String },
}

/// The alternative of a named choice `query` takes (`$W`'s index), `None`
/// for a query reading none: the key of the binders it binds and reads.
fn named_alternative(query: &IntentQuery) -> Option<usize> {
    query
        .exclusive_choice
        .as_ref()
        .filter(|choice| choice.choice_variable.is_some())
        .map(|choice| choice.alternative_index)
}

/// The one language of every query of `intents` (SQL when there is none):
/// a program plans as one workload of one language.
fn program_language(intents: &[Intent]) -> Result<QueryLanguage, IntentError> {
    let mut queries = intents.iter().flat_map(|intent| &intent.queries);
    let Some(first) = queries.next() else {
        return Ok(QueryLanguage::SQL(SqlDialect::DataFusionSQL));
    };
    match queries.find(|query| query.language != first.language) {
        Some(other) => Err(IntentError::MixedQueryLanguages {
            query_id: other.query_id.clone(),
        }),
        None => Ok(first.language.clone()),
    }
}

/// The workload a PromQL query text is lowered in
/// ([`lower_query_text`]): `data`'s series facts, made once per lowering and
/// its one query entry replaced per text.
fn promql_lowering_workload(data: &DataWorkload) -> PlanningWorkload {
    PlanningWorkload {
        query_workload: QueryWorkload {
            language: QueryLanguage::PromQL,
            query_batch: None,
            repeating_queries: None,
            group_latency_bounds: Vec::new(),
            free_variables: Vec::new(),
        },
        data_workload: Some(data.clone()),
    }
}

/// `text`, query `query`'s text with a query parameter (`$1`, `$2`, …) for
/// each free variable, lowered to IR: SQL over `catalog`, PromQL in `promql`
/// ([`promql_lowering_workload`]). The lowering with free variables then replaces
/// each parameter's conjunct by a free variable join.
async fn lower_query_text(
    query: &IntentQuery,
    text: &str,
    catalog: &SqlCatalog,
    promql: &mut PlanningWorkload,
) -> Result<Rc<OperatorNode>, IntentError> {
    let failed = |source| IntentError::Lowering {
        query_id: query.query_id.clone(),
        source,
    };
    if query.language != QueryLanguage::PromQL {
        return lower_sql(text, catalog)
            .await
            .map_err(|source| failed(LoweringError::Sql(source)));
    }
    // Any interval: lowering reads only the text and the series facts.
    promql.query_workload.repeating_queries = Some(vec![repeating_entry(
        text.to_string(),
        1_000,
        None,
        None,
        QueryRequirements {
            accuracy: query.accuracy.clone(),
            max_latency_ms: None,
            exact_bounds: false,
        },
    )]);
    match lower_promql_query_workload(promql)
        .map_err(|source| failed(LoweringError::Promql(source)))?
        .pop()
    {
        Some(QueryRoot::Operator(root)) => Ok(root),
        _ => Err(failed(LoweringError::Promql(
            PromqlError::UnsupportedFeature(
                "a PromQL query of a scalar result in an intent".into(),
            ),
        ))),
    }
}

/// The index of the ranked value column of a top-k result and the
/// aggregate it ranks, when `root` is one (SQL `ORDER BY agg DESC LIMIT k`
/// over a grouped aggregate): its columns are the ranking's partition keys,
/// the ranked value, then the inner aggregate's keys.
fn top_k_parts(root: &OperatorNode) -> Option<(usize, &OperatorNode)> {
    match root.non_asap()? {
        NonASAPOp::Aggregate {
            reduction,
            measures,
            child,
            ..
        } if matches!(measures.as_slice(), [Slot::Value(AggIntent::TopK { .. })]) => Some((
            reduction
                .expect_value()
                .group_keys()
                .map_or(0, |keys| keys.keys().len()),
            child,
        )),
        _ => None,
    }
}

/// Whether the result column at `output_position` of `root` holds its
/// column's heaviest values: `root` is a top-k without a partition, ranked
/// by the row count of an aggregate grouped by that one column, over every
/// row of its source in the window (no filter but a time range). Example:
/// `SELECT host, count(*) AS c FROM flows WHERE ts > … GROUP BY host ORDER
/// BY c DESC LIMIT 10` binding `host`. A ranking by a sum, by several keys
/// (`GROUP BY host, user`) or over filtered rows (`WHERE dst = 'db'`) is
/// not.
fn binds_heaviest_values(root: &OperatorNode, output_position: usize) -> bool {
    let Some((0, ranked)) = top_k_parts(root) else {
        return false;
    };
    let Some(NonASAPOp::Aggregate {
        reduction,
        measures,
        child,
        ..
    }) = ranked.non_asap()
    else {
        return false;
    };
    let one_key = reduction
        .expect_value()
        .group_keys()
        .is_some_and(|keys| keys.keys().len() == 1);
    // The top-k's columns: the ranked value, then the inner aggregate's key.
    let binds_the_key = output_position == 1;
    one_key
        && binds_the_key
        && matches!(measures.as_slice(), [Slot::Value(AggIntent::Count)])
        && reads_every_row(child)
}

/// The sources (tables) `node` and the operators below it scan.
fn sources_read(node: &OperatorNode) -> BTreeSet<String> {
    let mut sources = BTreeSet::new();
    let mut stack = vec![node];
    while let Some(node) = stack.pop() {
        if let Some(NonASAPOp::Scan { source, .. }) = node.non_asap() {
            sources.insert(source_name(source).to_string());
        }
        stack.extend(node.children().into_iter().map(|child| child.as_ref()));
    }
    sources
}

/// Whether `node` passes on every row of its source within a time range:
/// a scan without predicates under time ranges, shifts and projections of
/// plain columns only.
fn reads_every_row(node: &OperatorNode) -> bool {
    match node.non_asap() {
        Some(NonASAPOp::Scan { predicates, .. }) => predicates.is_empty(),
        Some(NonASAPOp::TimeRange { child, .. } | NonASAPOp::TimeShift { child, .. }) => {
            reads_every_row(child)
        }
        // A projection of plain columns only: a computed column may stand
        // for another than the one ranked.
        Some(NonASAPOp::Project { cols, child }) => {
            cols.iter()
                .all(|col| matches!(col.expr, ScalarExpr::Column(_)))
                && reads_every_row(child)
        }
        _ => false,
    }
}

/// The one column of `root`'s result named `name`; `None` when none or
/// several are.
fn unique_column(root: &OperatorNode, name: &str) -> Option<usize> {
    let mut matches = root
        .schema
        .fields
        .iter()
        .enumerate()
        .filter(|(_, field)| field.name == name);
    let (position, _) = matches.next()?;
    matches.next().is_none().then_some(position)
}

/// The column of `root`'s result that holds the select item named `name`;
/// `None` (the binder is refused) unless exactly one column does. A plan
/// that is not a top-k keeps the select list's names. A top-k does not
/// (its key columns are named by the inner aggregate's input): the item is
/// found in `unranked` (the query without ORDER BY / LIMIT, whose select
/// list reads the same inner aggregate), traced to that aggregate's column,
/// and that column found in the top-k's result: a key by its name, the
/// ranked measure as the ranked value.
fn binder_column(
    root: &OperatorNode,
    unranked: Option<&OperatorNode>,
    name: &str,
) -> Option<usize> {
    let Some((ranked_value, inner)) = top_k_parts(root) else {
        return unique_column(root, name);
    };
    let unranked = unranked?;
    let item = unique_column(unranked, name)?;
    let (aggregate, column) = match unranked.non_asap()? {
        NonASAPOp::Project { cols, child, .. } => match cols.get(item)?.expr {
            ScalarExpr::Column(column) => (child.as_ref(), column),
            _ => return None,
        },
        NonASAPOp::Aggregate { .. } => (unranked, item),
        _ => return None,
    };
    let names = |node: &OperatorNode| -> Vec<String> {
        node.schema.fields.iter().map(|f| f.name.clone()).collect()
    };
    if names(aggregate) != names(inner) {
        return None;
    }
    let keys = match inner.non_asap()? {
        NonASAPOp::Aggregate { reduction, .. } => reduction
            .expect_value()
            .group_keys()
            .map_or(0, |keys| keys.keys().len()),
        _ => return None,
    };
    if column >= keys {
        // The one measure past the keys is the ranked one.
        return (column == keys).then_some(ranked_value);
    }
    let key_name = &inner.schema.fields[column].name;
    let mut matches = root
        .schema
        .fields
        .iter()
        .enumerate()
        .filter(|(position, field)| *position != ranked_value && &field.name == key_name);
    let (position, _) = matches.next()?;
    matches.next().is_none().then_some(position)
}

/// A query every `interval_ms` at phase 0, known in advance, requested at
/// `requested_fraction` of those times (`None`: all), one alternative of
/// the exclusive choice `exclusive_choice` when given: the choice's name
/// and, for a named choice, the alternative's index.
fn repeating_entry(
    sql: String,
    interval_ms: u32,
    requested_fraction: Option<f64>,
    exclusive_choice: Option<(String, Option<usize>)>,
    requirements: QueryRequirements,
) -> RepeatingEntry {
    let (exclusive_choice, alternative_index) = exclusive_choice.unzip();
    RepeatingEntry {
        query: Query(sql),
        demand: RepeatedDemand::FixedIntervalAt {
            interval: RepetitionInterval(interval_ms),
            evaluation_phase: TimestampMs(0),
            requested_fraction,
            exclusive_choice,
            alternative_index: alternative_index.flatten(),
        },
        requirements,
        predictability: Predictability::Predictable { known_at: None },
        range_evaluation: None,
    }
}

/// Every scalar expression of the operators in `root`'s tree.
fn scalar_exprs_of(root: &Rc<OperatorNode>) -> Vec<&ScalarExpr> {
    let mut exprs = Vec::new();
    let mut pending = vec![root];
    while let Some(node) = pending.pop() {
        if let Operator::NonASAP(op) = &node.operator {
            exprs.extend(op.scalar_exprs());
        }
        pending.extend(node.operator.children());
    }
    exprs
}

/// Lower and plan `intents` (see the module doc) under `models`, in
/// `options.mode`; the report is `selected_plan_report`'s of the plan,
/// with the data facts the lowering assumes.
pub async fn plan_intents(
    intents: &[Intent],
    catalog: &SqlCatalog,
    data: &DataWorkload,
    models: PlanningModels<'_>,
    options: &IntentPlanningOptions,
) -> Result<(IntentPlan, SelectedPlanReport), IntentError> {
    let lowered = lower_intents_with_free_variables(intents, catalog, data, options).await?;
    let models = models.with_free_variable_serving(options.mode.free_variable_serving());
    let (plan, mut report) = match options.mode {
        IntentPlanningMode::QueryAtATime => plan_query_at_a_time(&lowered, models)?,
        IntentPlanningMode::IntentOnDemandFreeVariables | IntentPlanningMode::IntentFull => {
            plan_parsed(&lowered.parsed, models)?
        }
    };
    for fact in heaviest_values_of_another_source(&lowered) {
        if !report.assumed_data_facts.contains(&fact) {
            report.assumed_data_facts.push(fact);
        }
    }
    Ok((
        IntentPlan {
            planning_mode: options.mode,
            plan,
            intent_rounds: lowered.intent_rounds,
            group_query_indices: lowered
                .parsed
                .query_workload()
                .group_latency_bounds
                .iter()
                .map(|bound| bound.query_indices.clone())
                .collect(),
        },
        report,
    ))
}

/// The data facts `lowered` assumes (cost only): a free variable holding the
/// heaviest values of a column its binder ranks over other sources than
/// the query reading it, costed as that query's sources' heaviest values.
/// Example: q1 ranks the hosts of `flows`, q2 reads `host IN $Y` over
/// `auth`. A fact may repeat; [`plan_intents`] keeps each once.
fn heaviest_values_of_another_source(lowered: &IntentsWithFreeVariables) -> Vec<AssumedDataFact> {
    let roots = lowered.parsed.roots();
    let sources_of = |index: usize| -> BTreeSet<String> {
        roots[index]
            .operator_refs()
            .into_iter()
            .flat_map(|root| sources_read(root))
            .collect()
    };
    let mut facts = Vec::new();
    for query in lowered
        .intent_rounds
        .iter()
        .flat_map(|round| &round.queries)
    {
        let sources = sources_of(query.query_index);
        for id in &query.free_variables {
            let free_variable = lowered
                .parsed
                .query_workload()
                .free_variables
                .iter()
                .find(|h| &h.id == id)
                .expect("a query's free variables are in the free variable table");
            let (
                FreeVariableDomain::Relation {
                    holds_heaviest_values: true,
                    ..
                },
                FreeVariableSource::Upstream { query_index, .. },
            ) = (&free_variable.domain, &free_variable.bound_by)
            else {
                continue;
            };
            let ranked_sources = sources_of(*query_index);
            if ranked_sources == sources {
                continue;
            }
            facts.push(AssumedDataFact {
                sources: sources.iter().cloned().collect(),
                assumption: DataFactAssumption::HeaviestValuesOfAnotherSource {
                    variable: free_variables::variable_of(id).to_string(),
                    ranked_sources: ranked_sources.into_iter().collect(),
                },
            });
        }
    }
    facts
}

/// Each query of `lowered` planned alone (no state shared across queries),
/// the plans concatenated into one DAG and costed together. A query's
/// workload declares only the free variables its root reads, each bound by the asker:
/// a single-query workload has no upstream query, and both binding times
/// (`Round`, `Ask`) are above ingestion, so its plan is the same. The
/// installed free variables are the program's, with their binders.
fn plan_query_at_a_time(
    lowered: &IntentsWithFreeVariables,
    models: PlanningModels<'_>,
) -> Result<(InstallablePlan, SelectedPlanReport), IntentError> {
    let program = lowered.parsed.query_workload();
    let data = lowered.parsed.data_workload().cloned().unwrap_or_default();
    let entries = program.repeating_queries.as_deref().unwrap_or_default();
    let mut read_per_query: Vec<BTreeSet<FreeVariableId>> = vec![BTreeSet::new(); entries.len()];
    for (index, read) in lowered.parsed.free_variables_read() {
        read_per_query[index] = read;
    }
    let roots = lowered.parsed.roots();
    let mut dags = Vec::new();
    for (index, ((entry, root), read)) in entries.iter().zip(roots).zip(read_per_query).enumerate()
    {
        let free_variables = program
            .free_variables
            .iter()
            .filter(|free_variable| read.contains(&free_variable.id))
            .map(|free_variable| asap_types::workload::FreeVariable {
                bound_by: FreeVariableSource::Asker,
                ..free_variable.clone()
            })
            .collect();
        let workload = PlanningWorkload {
            query_workload: QueryWorkload {
                language: program.language.clone(),
                query_batch: None,
                repeating_queries: Some(vec![entry.clone()]),
                group_latency_bounds: Vec::new(),
                free_variables,
            },
            data_workload: Some(data.clone()),
        };
        let parsed = ParsedWorkload::from_roots(workload, vec![root]).map_err(PlanError::from)?;
        let (plan, _) = plan_parsed(&parsed, models)?;
        if !plan.dag.scalar_roots.is_empty() {
            let query_id = query_id_at(&lowered.intent_rounds, index)
                .expect("every query is in a round")
                .to_string();
            return Err(IntentError::ScalarQueryAtATime { query_id });
        }
        dags.push(plan.dag);
    }
    let all: Vec<QueryWorkloadEntry> = entries.iter().map(QueryWorkloadEntry::from).collect();
    Ok(installable_with_report(
        concatenated(dags),
        &all,
        program,
        &lowered.parsed.query_dependencies(),
        &data,
        models.cost_inputs,
    )?)
}

/// One DAG holding each of `dags`, node ids renumbered past the previous
/// ones: their roots in order, nothing shared.
fn concatenated(dags: Vec<PhysicalASAPDAG>) -> PhysicalASAPDAG {
    let mut out = PhysicalASAPDAG {
        nodes: Vec::new(),
        edges: Vec::new(),
        roots: Vec::new(),
        scalar_roots: Vec::new(),
    };
    // The first node id past every DAG appended so far.
    let mut offset = 0;
    for mut dag in dags {
        let next_offset = offset + dag.nodes.iter().map(|n| n.id + 1).max().unwrap_or(0);
        for node in &mut dag.nodes {
            node.id += offset;
            node.payload = node.payload.map_children(|&child| child + offset);
        }
        for edge in &mut dag.edges {
            edge.producer += offset;
            edge.consumer += offset;
        }
        out.nodes.extend(dag.nodes);
        out.edges.extend(dag.edges);
        out.roots.extend(dag.roots.iter().map(|root| root + offset));
        offset = next_offset;
    }
    out
}
