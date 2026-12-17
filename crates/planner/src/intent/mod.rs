//! Planning a SIL intent ([`plan_intents`]): lower each intent's queries
//! to one `PlanningWorkload` (placeholder IN-lists sized by the planner's
//! own estimate of each upstream's result rows), plan it, and say how a
//! data plane runs the plan round by round ([`IntentRound`]).

use asap_types::ir::Slot;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use asap_frontend_promql::{lower_promql_query_workload, PromqlError};
use asap_frontend_sil::{
    sql_without_order_by_and_limit, ExclusiveChoice, HolePosition, Intent, IntentGroupLatencyBound,
    IntentQuery, SilError,
};
use asap_frontend_sql::lower_sql;
use asap_stage0_memo::memo_of_queries;
use asap_types::accuracy::AccuracyTarget;
use asap_types::deployment_capabilities::{CandidateDescription, CandidateExclusion};
use asap_types::ir::operator::AggIntent;
use asap_types::ir::properties::ExecutionTiming;
use asap_types::ir::scalar::expr_ir::ScalarValue;
use asap_types::ir::schema::{DataType, FieldDataType};
use asap_types::ir::{NonASAPOp, Operator, OperatorNode, QueryRoot, ScalarExpr};
use asap_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use asap_types::stages::{Lifetime, PhysicalProperties};
use asap_types::workload::{bounds::source_name, AssumedDataFact, DataFactAssumption};
use asap_types::workload::{
    DataWorkload, GroupLatencyBound, PlanningWorkload, Predictability, Query, QueryLanguage,
    QueryRequirements, QueryWorkload, QueryWorkloadEntry, RepeatedDemand, RepeatingEntry,
    RepetitionInterval, SqlDialect, TimestampMs,
};
use serde::{Deserialize, Serialize};

use crate::installable::{executor_summaries_when_unrestricted, installable_with_report};

mod holes;
use crate::{
    e2e_plan, plan_installable, CostModel, FrontendInput, InstallablePlan, LoweringError,
    PlanError, PlanningModels, SelectedPlanReport, SqlCatalog, UserInput,
};
pub use holes::{lower_intents_with_holes, IntentsWithHoles, QueryWithHoles};

/// The most values one binding is planned with: a larger IN-list is
/// refused ([`IntentError::BindingTooLarge`]).
pub const MAX_PLACEHOLDERS_PER_BINDING: u64 = 10_000;

/// The longest interval a lightcone query is planned with, in ms
/// (`u32::MAX`, about 49.7 days; `lightcone_entry` uses the largest
/// multiple of the round interval below it): it is never issued, so it
/// adds almost no request cost, and it keeps a state's need decided by
/// its readers.
pub const LIGHTCONE_INTERVAL_MS: u32 = u32::MAX;

/// How much of the intent the planner sees at once (the "value of the
/// intent" comparison).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntentPlanningMode {
    /// Each query planned alone: no state shared across queries; a
    /// hole-dependent part runs at query time.
    QueryAtATime,
    /// The queries planned together (sharing allowed), but a
    /// hole-dependent part runs at query time: no state kept for every
    /// value a hole may take.
    IntentOnDemandHoles,
    /// The queries planned together, and a state covering every value a
    /// hole may take (its lightcone) may be kept when cheaper: planned
    /// once with one optional lightcone query per IN-list reader, whose
    /// states the plan may read but which it does not answer (cost model
    /// 1); under cost model 3, planned with the lightcone queries and
    /// without, the better plan kept (lower cost per second, else lower
    /// mean latency).
    #[default]
    IntentFull,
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
    /// The selected plan, as `plan_installable` returns it.
    pub plan: InstallablePlan,
    /// Plan queries the planner added (lightcone queries), which a round
    /// never issues: the plan's roots past the intent's queries. Empty
    /// under cost model 1, whose plan answers no lightcone query.
    pub lightcone_query_indices: Vec<usize>,
    /// One per clock of each intent (its queries on one interval), in
    /// program order, an intent's clocks in the order of their first query.
    pub intent_rounds: Vec<IntentRound>,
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
/// a round skips it when a variable it reads (`depends_on`) has an empty
/// bound set.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntentRoundQuery {
    pub query_id: String,
    /// Its position in `plan.query_texts` and `plan.dag.roots`.
    pub query_index: usize,
    /// The variable each result column binds; `None` for `_`.
    pub output_variables: Vec<Option<String>>,
    pub depends_on: Vec<VariableDependency>,
    pub bind_slots: Vec<BindSlot>,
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

/// A variable a query reads and where it comes from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VariableDependency {
    pub variable: String,
    pub upstream_query_id: String,
    /// The column of the upstream's result, as the executor returns it
    /// (`output_schema` of its plan root), that binds the variable: found
    /// by the select item's name, since a plan may reorder and rename
    /// columns (SQL's `ORDER BY c DESC LIMIT 10` is a top-k returning
    /// `[topk_10, host]`, a computed key named by its expression).
    pub output_position: usize,
}

/// One hole of a query as it is in the plan: the placeholder literals to
/// replace each round, and the query-time plan nodes holding them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindSlot {
    pub variable: String,
    pub position: HolePosition,
    /// `|$x|` the plan was costed with (an upper bound).
    pub planned_value_count: u64,
    pub placeholder_values: Vec<ScalarValue>,
    /// Empty before planning.
    pub plan_node_ids: Vec<PhysicalASAPNodeId>,
}

/// An intent lowered for planning: the workload and the rounds, without
/// plan node ids.
#[derive(Debug, Clone, PartialEq)]
pub struct LoweredIntents {
    /// The queries, and the data they are planned with: the caller's, with
    /// the heaviest-value placeholders the lowering adds.
    pub workload: PlanningWorkload,
    /// What the lowering assumes of the data (cost only), each once: a
    /// binding of the heaviest values ranked over another source than the
    /// query reading it.
    pub assumed_data_facts: Vec<AssumedDataFact>,
    pub lightcone_query_indices: Vec<usize>,
    pub intent_rounds: Vec<IntentRound>,
    /// The hole guard: for each bind slot, no candidate holding its first
    /// placeholder runs at ingestion time or is kept across evaluations.
    pub hole_exclusions: Vec<CandidateExclusion>,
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
    /// Bad input: neither the planner nor `KEYS ~n` bounds `$variable`.
    #[error("the size of ${variable} is unknown: declare the binder's KEYS ~n or its keys' distinct values")]
    BindingSizeUnknown { variable: String },
    /// Bad input: `$variable` may hold more values than a plan takes.
    #[error("${variable} may hold {values} values, more than {max}")]
    BindingTooLarge {
        variable: String,
        values: u64,
        max: u64,
    },
    /// Bad input: a comparison reads a variable that may hold several values.
    #[error("query {query_id} compares with ${variable}, which may hold {values} values")]
    ScalarHoleNeedsOneRow {
        query_id: String,
        variable: String,
        values: u64,
    },
    /// Unsupported: a variable of a type no placeholder is made for.
    #[error("${variable} has type {data_type}, not Utf8, Int64 or Float64")]
    UnsupportedVariableType { variable: String, data_type: String },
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
    /// Internal bug: the plan holds none of a slot's placeholders.
    #[error("internal: no plan node holds the placeholders of ${variable} in query {query_id}")]
    PlaceholderNotInPlan { query_id: String, variable: String },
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
    /// Internal bug: a placeholder is read before query time.
    #[error("internal: plan node {node} reads a placeholder of ${variable} before query time")]
    HoleReadBeforeQueryTime {
        node: PhysicalASAPNodeId,
        variable: String,
    },
}

/// What a reader of one variable needs of its binder: the binder, the
/// most rows one round returns (`None`: unknown), the variable's column in
/// the plan's result and its type, and the fraction of its clock's rounds
/// the binder is requested in.
struct BinderFacts {
    query_id: String,
    result_rows: Option<u64>,
    output_position: usize,
    column_type: FieldDataType,
    requested_fraction: f64,
    /// Whether it keeps the top k by count (a count-ranked `ORDER BY …
    /// DESC LIMIT k`, [`binds_heaviest_values`]): its values are the heaviest of
    /// their column.
    binds_heaviest_values: bool,
    /// The sources its query reads (`flows` for a top-k over `flows`).
    sources: BTreeSet<String>,
    /// The named choice (`W`) the binder is an alternative of, if any: its
    /// readers take the same alternative.
    choice_variable: Option<String>,
}

/// The alternative of a named choice `query` takes (`$W`'s index), 0 for a
/// query reading none: the key of the binders it binds and reads.
fn named_alternative(query: &IntentQuery) -> usize {
    query
        .exclusive_choice
        .as_ref()
        .filter(|choice| choice.choice_variable.is_some())
        .map_or(0, |choice| choice.alternative_index)
}

/// Lower `intents` over `catalog`'s tables and `data`'s facts: each query
/// in round order, its holes replaced by placeholders as many as the
/// planner bounds its binder's result rows (Stage 0's $n_q$; `KEYS ~n`
/// when unbounded), on its clock's interval requested at its trigger rate
/// times its upstreams' fraction (the smallest),
/// its requirements carried; in [`IntentPlanningMode::IntentFull`] one
/// lightcone query per IN-list reader.
pub async fn lower_intents(
    intents: &[Intent],
    catalog: &SqlCatalog,
    data: &DataWorkload,
    options: &IntentPlanningOptions,
) -> Result<LoweredIntents, IntentError> {
    // A query with a choice is overridden by its written id (`q3` for
    // `q3#0`, `q3#1`).
    let written_id = |query: &IntentQuery| -> String {
        query.exclusive_choice.as_ref().map_or_else(
            || query.query_id.clone(),
            |choice| choice.choice_query_id.clone(),
        )
    };
    let language = program_language(intents)?;
    let mut promql = promql_lowering_workload(data);
    for (query_id, rate) in &options.trigger_rate_overrides {
        let known = intents
            .iter()
            .flat_map(|intent| &intent.queries)
            .any(|query| &written_id(query) == query_id);
        let dependent = intents
            .iter()
            .flat_map(|intent| &intent.queries)
            .any(|query| &written_id(query) == query_id && !query.holes.is_empty());
        if !known || !dependent || !(*rate > 0.0 && *rate <= 1.0) {
            return Err(IntentError::InvalidRateOverride(format!(
                "{query_id}: {rate} (a query of the intent reading a variable, a rate in (0, 1])"
            )));
        }
    }
    let mut entries: Vec<RepeatingEntry> = Vec::new();
    let mut lightcones: Vec<RepeatingEntry> = Vec::new();
    let mut intent_rounds = Vec::new();
    let mut group_latency_bounds = Vec::new();
    let mut hole_exclusions = Vec::new();
    // Per (intent, variable), the index of its first placeholder: each
    // variable's placeholders are its own, so no plan node (nor memo group
    // shared by hash-consing) holds two variables' placeholders. The
    // readers of one variable share its placeholders.
    let mut first_placeholder: BTreeMap<(usize, String), u64> = BTreeMap::new();
    let mut placeholder_count = 0u64;
    // The data facts the lowering assumes, each once.
    let mut assumed_data_facts: Vec<AssumedDataFact> = Vec::new();
    // Every placeholder of each binding of the heaviest values, after those
    // the caller lists.
    let mut heaviest_value_placeholders = data.heaviest_value_placeholders.clone();
    for (intent_index, intent) in intents.iter().enumerate() {
        // Each variable's binder, by variable name and the alternative of
        // the named choice it binds under (0 for none): `q3#1` reads `$U`
        // from `q1#1`.
        let mut binders: BTreeMap<(String, usize), BinderFacts> = BTreeMap::new();
        let mut queries = Vec::new();
        for query in &intent.queries {
            let query_id = query.query_id.clone();
            let alternative = named_alternative(query);
            let binder_of = |variable: &str| {
                binders
                    .get(&(variable.to_string(), alternative))
                    .or_else(|| binders.get(&(variable.to_string(), 0)))
            };
            // Its variables' upstream binders.
            let upstream: Vec<&BinderFacts> = query
                .input_variables()
                .into_iter()
                .filter_map(binder_of)
                .collect();
            let own_rate = options
                .trigger_rate_overrides
                .get(&written_id(query))
                .copied()
                .unwrap_or(query.trigger_rate);
            // Dependents of one upstream fire together, so the smallest
            // upstream fraction bounds a query's; an alternative of a choice
            // is asked at its probability of that. An upstream that is the
            // same alternative of the same named choice runs only in the
            // rounds taking it, so its fraction counts given the
            // alternative: `q3#0` reading `q1#0` (0.6) and `q5` (0.5) is
            // 0.6 × min(0.6 / 0.6, 0.5) = 0.3.
            let (choice_probability, choice_variable) = query
                .exclusive_choice
                .as_ref()
                .map_or((1.0, None), |choice| {
                    (choice.probability, choice.choice_variable.as_ref())
                });
            let requested_fraction = own_rate
                * choice_probability
                * upstream
                    .iter()
                    .map(|binder| match choice_variable {
                        Some(_) if binder.choice_variable.as_ref() == choice_variable => {
                            binder.requested_fraction / choice_probability
                        }
                        _ => binder.requested_fraction,
                    })
                    .fold(1.0, f64::min);
            let interval_ms = u32::try_from(query.round_interval_ms).map_err(|_| {
                IntentError::IntervalTooLong {
                    query_id: query_id.clone(),
                    round_interval_ms: query.round_interval_ms,
                }
            })?;
            // Placeholders and bind slots.
            let mut placeholder_texts: BTreeMap<String, Vec<String>> = BTreeMap::new();
            let mut bind_slots = Vec::new();
            let mut depends_on = Vec::new();
            // The bound variables of the heaviest values it reads, with
            // the sources their binders rank.
            let mut heaviest_binders: Vec<(String, BTreeSet<String>)> = Vec::new();
            // The holes of bound variables first: a variable the asker binds
            // takes its type from the query lowered with the others.
            let mut holes: Vec<_> = query.holes.iter().collect();
            holes.sort_by_key(|hole| binder_of(&hole.variable).is_none());
            for hole in holes {
                let binder = binder_of(&hole.variable);
                let values = match binder {
                    Some(binder) => {
                        binder
                            .result_rows
                            .ok_or_else(|| IntentError::BindingSizeUnknown {
                                variable: hole.variable.clone(),
                            })?
                    }
                    // Bound by the asker: one value at each ask.
                    None => 1,
                };
                if values > MAX_PLACEHOLDERS_PER_BINDING {
                    return Err(IntentError::BindingTooLarge {
                        variable: hole.variable.clone(),
                        values,
                        max: MAX_PLACEHOLDERS_PER_BINDING,
                    });
                }
                if hole.position == HolePosition::Comparison && values != 1 {
                    return Err(IntentError::ScalarHoleNeedsOneRow {
                        query_id,
                        variable: hole.variable.clone(),
                        values,
                    });
                }
                let column_type = match binder {
                    Some(binder) => binder.column_type.clone(),
                    None => {
                        asker_column_type(
                            query,
                            &hole.variable,
                            &placeholder_texts,
                            placeholder_count,
                            catalog,
                        )
                        .await?
                    }
                };
                let first = *first_placeholder
                    .entry((intent_index, hole.variable.clone()))
                    .or_insert_with(|| {
                        let first = placeholder_count;
                        placeholder_count += values.max(1);
                        first
                    });
                let (texts, placeholder_values) = match query.language {
                    // A label value set: the regex of the values as they are,
                    // which the plan holds as one string.
                    QueryLanguage::PromQL => {
                        let (_, values) =
                            placeholders(&hole.variable, Some(&column_type), first, values)?;
                        let raw: Vec<String> = values
                            .iter()
                            .map(|value| match value {
                                ScalarValue::Utf8(text) => Ok(text.clone()),
                                _ => Err(IntentError::UnsupportedVariableType {
                                    variable: hole.variable.clone(),
                                    data_type: format!("{column_type:?} (a label is Utf8)"),
                                }),
                            })
                            .collect::<Result<_, _>>()?;
                        let regex = ScalarValue::Utf8(raw.join("|"));
                        (raw, vec![regex])
                    }
                    _ => placeholders(&hole.variable, Some(&column_type), first, values)?,
                };
                if let Some(binder) = binder.filter(|_| {
                    !depends_on
                        .iter()
                        .any(|d: &VariableDependency| d.variable == hole.variable)
                }) {
                    depends_on.push(VariableDependency {
                        variable: hole.variable.clone(),
                        upstream_query_id: binder.query_id.clone(),
                        output_position: binder.output_position,
                    });
                }
                for timing_or_kept in [
                    CandidateExclusion {
                        timing: Some(ExecutionTiming::IngestionTime),
                        reads_constant: Some(placeholder_values[0].clone()),
                        ..CandidateExclusion::default()
                    },
                    CandidateExclusion {
                        kept_across_evaluations: Some(true),
                        reads_constant: Some(placeholder_values[0].clone()),
                        ..CandidateExclusion::default()
                    },
                ] {
                    if !hole_exclusions.contains(&timing_or_kept) {
                        hole_exclusions.push(timing_or_kept);
                    }
                }
                // An `IN $Y` or a `= $Y` of a top-1 reads them as an
                // `IN`-list; another comparison reads no value set.
                if let Some(binder) = binder.filter(|binder| binder.binds_heaviest_values) {
                    heaviest_binders.push((hole.variable.clone(), binder.sources.clone()));
                    for placeholder in &placeholder_values {
                        if !heaviest_value_placeholders.contains(placeholder) {
                            heaviest_value_placeholders.push(placeholder.clone());
                        }
                    }
                }
                placeholder_texts.insert(hole.variable.clone(), texts);
                if !bind_slots
                    .iter()
                    .any(|s: &BindSlot| s.variable == hole.variable && s.position == hole.position)
                {
                    bind_slots.push(BindSlot {
                        variable: hole.variable.clone(),
                        position: hole.position,
                        planned_value_count: values,
                        placeholder_values,
                        plan_node_ids: Vec::new(),
                    });
                }
            }
            let query_text = query.text_with_placeholders(&placeholder_texts);
            let root = lower_query_text(query, &query_text, catalog, &mut promql).await?;
            // A binding of the heaviest values of another source's column:
            // costed as this query's sources' heaviest values, an
            // assumption (cost only).
            let sources = sources_read(&root);
            for (variable, ranked_sources) in heaviest_binders.drain(..) {
                if ranked_sources != sources {
                    let fact = AssumedDataFact {
                        sources: sources.iter().cloned().collect(),
                        assumption: DataFactAssumption::HeaviestValuesOfAnotherSource {
                            variable,
                            ranked_sources: ranked_sources.into_iter().collect(),
                        },
                    };
                    if !assumed_data_facts.contains(&fact) {
                        assumed_data_facts.push(fact);
                    }
                }
            }
            if query.output_variables.iter().any(Option::is_some) {
                let estimated =
                    memo_of_queries(&[QueryRoot::Operator(root.clone())], &[None], data, &[])
                        .ok()
                        .and_then(|memo| memo.queries()[0].number_of_values_per_query_evaluation);
                let promql = query.language == QueryLanguage::PromQL;
                let names = match promql {
                    true => Vec::new(),
                    false => query.result_column_names(),
                };
                // A top-k result keeps no select aliases; the query unranked
                // (same select list over the same inner aggregate) gives them.
                let unranked = match top_k_parts(&root) {
                    Some(_) if !promql => {
                        lower_sql(&sql_without_order_by_and_limit(&query_text), catalog)
                            .await
                            .ok()
                    }
                    _ => None,
                };
                let fields = &root.schema.fields;
                // A PromQL result has no select list: its label (Utf8)
                // columns, in order, are what binders bind.
                let label_columns: Vec<usize> = (0..fields.len())
                    .filter(|&c| fields[c].plain_dtype() == Some(&DataType::Utf8))
                    .collect();
                for (select_position, variable) in query.output_variables.iter().enumerate() {
                    let Some(variable) = variable else { continue };
                    let output_position = match names.get(select_position).cloned().flatten() {
                        _ if promql => label_columns.get(select_position).copied(),
                        Some(name) => binder_column(&root, unranked.as_deref(), &name),
                        // An unnamed item is bound only when it is the one
                        // column of a one-item select list (`SELECT max(x)`).
                        None => (names.len() == 1 && fields.len() == 1 && unranked.is_none())
                            .then_some(0),
                    }
                    .ok_or_else(|| IntentError::BindingColumnNotFound {
                        query_id: query_id.clone(),
                        variable: variable.clone(),
                    })?;
                    binders.insert(
                        (variable.clone(), alternative),
                        BinderFacts {
                            query_id: query_id.clone(),
                            result_rows: estimated.or(query.declared_result_rows),
                            output_position,
                            column_type: fields[output_position].dtype.clone(),
                            requested_fraction,
                            binds_heaviest_values: binds_heaviest_values(&root, output_position),
                            sources: sources.clone(),
                            choice_variable: query
                                .exclusive_choice
                                .as_ref()
                                .and_then(|choice| choice.choice_variable.clone()),
                        },
                    );
                }
            }
            let query_index = entries.len();
            entries.push(repeating_entry(
                query_text,
                interval_ms,
                (requested_fraction < 1.0).then_some(requested_fraction),
                query.exclusive_choice.as_ref().map(|choice| {
                    match &choice.choice_variable {
                        // One choice of the intent, read by several queries.
                        Some(variable) => (
                            format!("{}.{variable}", intent.name),
                            Some(choice.alternative_index),
                        ),
                        None => (choice.choice_query_id.clone(), None),
                    }
                }),
                QueryRequirements {
                    accuracy: query.accuracy.clone(),
                    max_latency_ms: query.max_latency_ms,
                },
            ));
            if options.mode == IntentPlanningMode::IntentFull {
                if let Some(entry) = lightcone_entry(query, query.round_interval_ms, catalog).await
                {
                    lightcones.push(entry);
                }
            }
            queries.push(IntentRoundQuery {
                query_id: query_id.clone(),
                query_index,
                output_variables: query.output_variables.clone(),
                depends_on,
                bind_slots,
                accuracy: query.accuracy.clone(),
                max_latency_ms: query.max_latency_ms,
                exclusive_choice: query.exclusive_choice.clone(),
            });
        }
        for bound in &intent.group_latency_bounds {
            group_latency_bounds.push(GroupLatencyBound {
                query_indices: bound
                    .query_ids
                    .iter()
                    .map(|id| {
                        queries
                            .iter()
                            .find(|q: &&IntentRoundQuery| &q.query_id == id)
                            .expect("checked by the parser")
                            .query_index
                    })
                    .collect(),
                max_latency_ms: bound.max_latency_ms,
            });
        }
        // One entry per clock, in the order of their first query; the
        // parser put each group's queries on one clock.
        let mut clocks: Vec<IntentRound> = Vec::new();
        for (query, round_query) in intent.queries.iter().zip(queries) {
            let at = match clocks
                .iter()
                .position(|clock| clock.round_interval_ms == query.round_interval_ms)
            {
                Some(at) => at,
                None => {
                    clocks.push(IntentRound {
                        intent_name: intent.name.clone(),
                        round_interval_ms: query.round_interval_ms,
                        queries: Vec::new(),
                        group_latency_bounds: Vec::new(),
                    });
                    clocks.len() - 1
                }
            };
            clocks[at].queries.push(round_query);
        }
        for bound in &intent.group_latency_bounds {
            let clock = clocks
                .iter_mut()
                .find(|clock| {
                    clock
                        .queries
                        .iter()
                        .any(|q| q.query_id == bound.query_ids[0])
                })
                .expect("checked by the parser");
            clock.group_latency_bounds.push(bound.clone());
        }
        intent_rounds.extend(clocks);
    }
    let lightcone_query_indices = (entries.len()..entries.len() + lightcones.len()).collect();
    entries.extend(lightcones);
    let lowered_data = DataWorkload {
        heaviest_value_placeholders,
        ..data.clone()
    };
    Ok(LoweredIntents {
        workload: PlanningWorkload {
            query_workload: QueryWorkload {
                language,
                query_batch: None,
                repeating_queries: Some(entries),
                group_latency_bounds,
                optional_query_count: 0,
                holes: Vec::new(),
            },
            data_workload: Some(lowered_data),
        },
        assumed_data_facts,
        lightcone_query_indices,
        intent_rounds,
        hole_exclusions,
    })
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
            optional_query_count: 0,
            holes: Vec::new(),
        },
        data_workload: Some(data.clone()),
    }
}

/// `text`, query `query` with its holes filled, lowered to IR: SQL over
/// `catalog`, PromQL in `promql` ([`promql_lowering_workload`]).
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

/// The frontend input of a workload of `language`.
fn frontend_input<'a>(language: &QueryLanguage, catalog: &'a SqlCatalog) -> FrontendInput<'a> {
    match language {
        QueryLanguage::PromQL => FrontendInput::Promql,
        _ => FrontendInput::Sql { catalog },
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

/// `query`'s lightcone as a workload entry, when it has one that lowers.
async fn lightcone_entry(
    query: &IntentQuery,
    round_interval_ms: u64,
    catalog: &SqlCatalog,
) -> Option<RepeatingEntry> {
    let sql = query.lightcone_sql()?;
    lower_sql(&sql, catalog).await.ok()?;
    // The largest multiple of the round interval that fits, so its
    // evaluations stay on the rounds' grid.
    let round = u32::try_from(round_interval_ms).ok()?;
    let interval_ms = LIGHTCONE_INTERVAL_MS / round * round;
    Some(repeating_entry(
        sql,
        interval_ms,
        None,
        None,
        QueryRequirements {
            accuracy: query.accuracy.clone(),
            max_latency_ms: None,
        },
    ))
}

/// The type of `$variable`, which the asker binds (no query of the intent
/// does), in `query`: the first of Utf8, Int64 and Float64 whose
/// placeholder the query, lowered with `placeholder_texts` for its other
/// variables, compares with an expression as it is, not cast to the
/// placeholder's type. The probe is placeholder `unused`, which no other
/// variable holds. `host = $H` over a Utf8 `host` gives Utf8.
async fn asker_column_type(
    query: &IntentQuery,
    variable: &str,
    placeholder_texts: &BTreeMap<String, Vec<String>>,
    unused: u64,
    catalog: &SqlCatalog,
) -> Result<FieldDataType, IntentError> {
    for data_type in [DataType::Utf8, DataType::Int64, DataType::Float64] {
        let column_type = FieldDataType::Plain(data_type);
        let (texts, values) = placeholders(variable, Some(&column_type), unused, 1)?;
        let mut texts_with = placeholder_texts.clone();
        texts_with.insert(variable.to_string(), texts);
        let Ok(root) = lower_sql(&query.text_with_placeholders(&texts_with), catalog).await else {
            continue;
        };
        if compares_with(&root, &values[0]) {
            return Ok(column_type);
        }
    }
    Err(IntentError::UnsupportedVariableType {
        variable: variable.to_string(),
        data_type: "none of Utf8, Int64 or Float64".to_string(),
    })
}

/// Whether a scalar expression in `root`'s tree compares an uncast
/// expression with the literal `value`, by a comparison or an IN list.
fn compares_with(root: &Rc<OperatorNode>, value: &ScalarValue) -> bool {
    let literal = |expr: &ScalarExpr| matches!(expr, ScalarExpr::Literal(v) if v == value);
    let uncast = |expr: &ScalarExpr| !matches!(expr, ScalarExpr::Cast { .. });
    let mut pending: Vec<&ScalarExpr> = scalar_exprs_of(root);
    while let Some(expr) = pending.pop() {
        let found = match expr {
            ScalarExpr::Compare { left, right, .. } => {
                (literal(right) && uncast(left)) || (literal(left) && uncast(right))
            }
            ScalarExpr::InList { expr, list, .. } => uncast(expr) && list.iter().any(literal),
            _ => false,
        };
        if found {
            return true;
        }
        pending.extend(expr.children());
    }
    false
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

/// `values` distinct placeholders of `$variable` for a column of
/// `column_type`, numbered from `first` (placeholder `k` of the program):
/// their SQL literal texts and their values as the plan holds them. Utf8
/// `'__sil_Y_<k>'`; Int64 `i64::MAX - k`; Float64 `1e300 + k · 1e290`.
fn placeholders(
    variable: &str,
    column_type: Option<&FieldDataType>,
    first: u64,
    values: u64,
) -> Result<(Vec<String>, Vec<ScalarValue>), IntentError> {
    let unsupported = || IntentError::UnsupportedVariableType {
        variable: variable.to_string(),
        data_type: format!("{column_type:?}"),
    };
    let Some(FieldDataType::Plain(data_type)) = column_type else {
        return Err(unsupported());
    };
    let pairs: Vec<(String, ScalarValue)> = (first..first + values.max(1))
        .map(|i| match data_type {
            DataType::Utf8 => {
                let text = format!("__sil_{variable}_{i}");
                Ok((format!("'{text}'"), ScalarValue::Utf8(text)))
            }
            DataType::Int64 => {
                let value = i64::MAX - i as i64;
                Ok((value.to_string(), ScalarValue::Int64(value)))
            }
            DataType::Float64 => {
                let value = 1e300 + i as f64 * 1e290;
                Ok((format!("{value:e}"), ScalarValue::Float64(value)))
            }
            _ => Err(unsupported()),
        })
        .collect::<Result<_, _>>()?;
    Ok(pairs.into_iter().unzip())
}

/// Lower and plan `intents` (see the module doc) under `models`, in
/// `options.mode`; the report is `selected_plan_report`'s of the plan.
pub async fn plan_intents(
    intents: &[Intent],
    catalog: &SqlCatalog,
    data: &DataWorkload,
    models: PlanningModels<'_>,
    options: &IntentPlanningOptions,
) -> Result<(IntentPlan, SelectedPlanReport), IntentError> {
    let lowered = lower_intents(intents, catalog, data, options).await?;
    let plan_joint = |lowered: &LoweredIntents| {
        let mut capabilities = models.deployment_capabilities.clone();
        capabilities
            .excluded_candidates
            .extend(lowered.hole_exclusions.iter().cloned());
        let workload = lowered.workload.clone();
        async move {
            plan_installable(UserInput::new(
                &workload,
                frontend_input(&workload.query_workload.language, catalog),
                models.with_deployment_capabilities(&capabilities),
            ))
            .await
        }
    };
    let (lowered, (plan, mut report)) = match options.mode {
        IntentPlanningMode::QueryAtATime => {
            let mut capabilities = models.deployment_capabilities.clone();
            capabilities
                .excluded_candidates
                .extend(lowered.hole_exclusions.iter().cloned());
            let planned = plan_query_at_a_time(&lowered, catalog, models, &capabilities).await?;
            (lowered, planned)
        }
        IntentPlanningMode::IntentOnDemandHoles => {
            let planned = plan_joint(&lowered).await?;
            (lowered, planned)
        }
        // Under cost model 1, one plan with the lightcone queries optional
        // (`QueryWorkload::optional_query_count`): the plan may read their
        // states but answers none of them, so it costs no more than the plan
        // without them or with all of them answered. Under cost model 3
        // (which takes no optional queries), the plans with the lightcone
        // queries and without, the better kept. A plan with them that fails falls back to the
        // plan without them.
        IntentPlanningMode::IntentFull => {
            let without = without_lightcones(&lowered);
            if lowered.lightcone_query_indices.is_empty() {
                let planned = plan_joint(&without).await?;
                (without, planned)
            } else if matches!(models.cost_inputs.cost_model, CostModel::UsageOverTime(_)) {
                let mut once = lowered.clone();
                once.workload.query_workload.optional_query_count =
                    lowered.lightcone_query_indices.len();
                match plan_joint(&once).await {
                    Ok(planned) => (without, planned),
                    Err(_) => {
                        let planned = plan_joint(&without).await?;
                        (without, planned)
                    }
                }
            } else {
                let planned_without = plan_joint(&without).await?;
                match plan_joint(&lowered).await {
                    Ok(planned_with) if better(&planned_with.1, &planned_without.1, &lowered) => {
                        (lowered, planned_with)
                    }
                    _ => (without, planned_without),
                }
            }
        }
    };
    for fact in &lowered.assumed_data_facts {
        if !report.assumed_data_facts.contains(fact) {
            report.assumed_data_facts.push(fact.clone());
        }
    }
    let mut intent_rounds = lowered.intent_rounds;
    for round in &mut intent_rounds {
        for query in &mut round.queries {
            for slot in &mut query.bind_slots {
                slot.plan_node_ids = nodes_holding(&plan.dag, &slot.placeholder_values)?;
                if slot.plan_node_ids.is_empty() {
                    return Err(IntentError::PlaceholderNotInPlan {
                        query_id: query.query_id.clone(),
                        variable: slot.variable.clone(),
                    });
                }
            }
        }
    }
    Ok((
        IntentPlan {
            planning_mode: options.mode,
            plan,
            lightcone_query_indices: lowered.lightcone_query_indices,
            intent_rounds,
        },
        report,
    ))
}

/// `lowered` without its lightcone queries: the workload and rounds
/// `IntentOnDemandHoles` lowers to.
fn without_lightcones(lowered: &LoweredIntents) -> LoweredIntents {
    let mut without = lowered.clone();
    if let Some(entries) = without.workload.query_workload.repeating_queries.as_mut() {
        entries.truncate(entries.len() - lowered.lightcone_query_indices.len());
    }
    without.lightcone_query_indices.clear();
    without
}

/// Whether `with` (the plan with lightcone queries) is better than
/// `without`: a lower cost per second, or under cost model 3 (no unit costs) a
/// lower mean latency of the intent's queries (lightcone queries left out).
fn better(
    with: &SelectedPlanReport,
    without: &SelectedPlanReport,
    lowered: &LoweredIntents,
) -> bool {
    if let (Some(with), Some(without)) = (with.cost_per_second, without.cost_per_second) {
        return with < without;
    }
    let mean = |report: &SelectedPlanReport| {
        let (weighted, weights) = report
            .predicted_usage
            .per_query
            .iter()
            .enumerate()
            .filter(|(index, _)| !lowered.lightcone_query_indices.contains(index))
            .fold((0.0, 0.0), |(sum, total), (_, query)| {
                (
                    sum + query.latency_ms * query.evaluations_per_second,
                    total + query.evaluations_per_second,
                )
            });
        weighted / f64::max(weights, f64::MIN_POSITIVE)
    };
    mean(with) < mean(without)
}

/// Each query planned alone (no state shared across queries), the plans
/// concatenated into one DAG and costed together.
async fn plan_query_at_a_time(
    lowered: &LoweredIntents,
    catalog: &SqlCatalog,
    models: PlanningModels<'_>,
    capabilities: &asap_types::deployment_capabilities::DeploymentCapabilities,
) -> Result<(InstallablePlan, SelectedPlanReport), IntentError> {
    let capabilities = executor_summaries_when_unrestricted(capabilities);
    // The lowered data: the caller's with the heaviest-value bindings.
    let data = lowered.workload.data_workload.clone().unwrap_or_default();
    let entries: Vec<RepeatingEntry> = lowered
        .workload
        .query_workload
        .repeating_queries
        .clone()
        .unwrap_or_default();
    let mut dags = Vec::new();
    for (index, entry) in entries.iter().enumerate() {
        let workload = PlanningWorkload {
            query_workload: QueryWorkload {
                language: lowered.workload.query_workload.language.clone(),
                query_batch: None,
                repeating_queries: Some(vec![entry.clone()]),
                group_latency_bounds: Vec::new(),
                optional_query_count: 0,
                holes: Vec::new(),
            },
            data_workload: Some(data.clone()),
        };
        let output = e2e_plan(UserInput::new(
            &workload,
            frontend_input(&workload.query_workload.language, catalog),
            models.with_deployment_capabilities(&capabilities),
        ))
        .await?;
        if !output.plan.scalar_roots.is_empty() {
            return Err(IntentError::ScalarQueryAtATime {
                query_id: format!("#{index}"),
            });
        }
        dags.push(output.plan);
    }
    let all: Vec<QueryWorkloadEntry> = entries.iter().map(QueryWorkloadEntry::from).collect();
    // Query at a time plans the placeholder texts, which read no hole.
    Ok(installable_with_report(
        concatenated(dags),
        &all,
        &data,
        models.cost_inputs,
        &[],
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

/// The nodes of `dag` whose own scalar expressions hold one of `values`;
/// Err when one of them runs before query time or is kept across
/// evaluations (the hole guard failed: an internal bug).
fn nodes_holding(
    dag: &PhysicalASAPDAG,
    values: &[ScalarValue],
) -> Result<Vec<PhysicalASAPNodeId>, IntentError> {
    let mut held = Vec::new();
    for node in &dag.nodes {
        let properties = PhysicalProperties::new(node.output_state.timing, node.lifetime)
            .expect("a plan node's timing and lifetime go together");
        let description = CandidateDescription {
            operator: &node.payload,
            parameters: node.parameters.as_ref(),
            physical_properties: properties,
            read_summary_type: None,
        };
        let holds = values.iter().any(|value| {
            CandidateExclusion {
                reads_constant: Some(value.clone()),
                ..CandidateExclusion::default()
            }
            .matches(&description)
        });
        if !holds {
            continue;
        }
        if node.output_state.timing != ExecutionTiming::QueryTime
            || matches!(node.lifetime, Lifetime::AcrossEvaluations(_))
        {
            return Err(IntentError::HoleReadBeforeQueryTime {
                node: node.id,
                variable: format!("{:?}", values[0]),
            });
        }
        held.push(node.id);
    }
    Ok(held)
}
