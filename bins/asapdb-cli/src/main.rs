use std::path::{Path, PathBuf};

use anyhow::Context;
use asap_collector_contract::capabilities::CollectorCapabilities;
use asap_planner::{InstallablePlan, PlanningWorkload};
use clap::{Parser, Subcommand, ValueEnum};
use planner::collector_views::collector_sub_dag;
use planner::{
    load_plan, parallelism_view, plan_parallelism, plan_workload, save_plan, save_report,
    DeploymentInputs, ParallelismInputs,
};

/// Plan a workload (the flags below), or print a plan's parallelism
/// (`asapdb-cli parallelism`).
#[derive(Parser)]
#[command(
    name = "asapdb-cli",
    args_conflicts_with_subcommands = true,
    subcommand_negates_reqs = true
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    #[command(flatten)]
    args: Args,
}

#[derive(Subcommand)]
enum Command {
    /// Print how the engines run a plan: each task (node parallelism), its
    /// data parallelism, merge points and build timing, as text, a text
    /// timeline (the tasks on their threads over schematic time), JSON
    /// (`asapdb-parallelism/v1`) or one HTML page that opens offline.
    /// Without thread flags, the server's defaults on `--cores` cores.
    Parallelism(ParallelismArgs),
}

#[derive(clap::Args)]
struct ParallelismArgs {
    /// A plan file (`asapdb-cli --out`).
    #[arg(
        long,
        required_unless_present = "workload",
        conflicts_with = "workload",
        help_heading = "Input"
    )]
    plan: Option<PathBuf>,
    /// A Planner `PlanningWorkload` (JSON), planned with this backend's
    /// default deployment inputs, in place of `--plan`.
    #[arg(long, help_heading = "Input")]
    workload: Option<PathBuf>,
    /// The cores the server's default thread counts are taken from
    /// (default: this host's).
    #[arg(long, help_heading = "Threads")]
    cores: Option<u32>,
    /// Ingest shards (the server's `--ingest-threads`; default a quarter of
    /// the cores, at least 1).
    #[arg(long, help_heading = "Threads")]
    shards: Option<u32>,
    /// Close-time workers (the server's `--precompute-threads`; default a
    /// quarter of the cores, 1 to 4).
    #[arg(long, help_heading = "Threads")]
    close_time_workers: Option<u32>,
    /// Query workers (the server's `--query-threads`; default one per core).
    #[arg(long, help_heading = "Threads")]
    query_workers: Option<u32>,
    /// Whether a task may be built as samples arrive (the server's
    /// `--precompute-mode push`, its default); `false` builds every task
    /// when its window closes.
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true",
        action = clap::ArgAction::Set, help_heading = "Threads")]
    build_as_samples_arrive: bool,
    /// Compute a query-time OneEvaluation node in every query's run (the
    /// server's `--no-shared-results`).
    #[arg(long, help_heading = "Threads")]
    no_shared_results: bool,
    /// Output format.
    #[arg(long, value_enum, default_value_t = ViewFormat::Text, help_heading = "Output")]
    format: ViewFormat,
    /// Where to write the output (default: standard output).
    #[arg(long, help_heading = "Output")]
    out: Option<PathBuf>,
}

#[derive(Clone, Copy, ValueEnum)]
enum ViewFormat {
    /// Plain text.
    Text,
    /// The timeline as text: the tasks on the threads that run them, over
    /// a few windows of schematic time.
    TimelineText,
    /// JSON (`asapdb-parallelism/v1`).
    Json,
    /// One HTML page that opens offline.
    Html,
}

/// Plan a workload with ASAPPlanner and write the selected plan; or, with
/// `--plan`, read a plan written before. With `--collector-capabilities`,
/// also write the part of the plan the collector runs
/// (`--emit-collector-views`).
#[derive(clap::Args)]
struct Args {
    /// Planner `PlanningWorkload` (JSON).
    #[arg(
        long,
        required_unless_present = "plan",
        requires = "out",
        help_heading = "Inputs"
    )]
    workload: Option<PathBuf>,
    /// A plan this command wrote before, in place of planning `--workload`:
    /// only its collector views are written.
    #[arg(
        long,
        requires = "collector_capabilities",
        conflicts_with_all = [
            "workload", "out", "report", "deployment_capabilities", "cost_inputs",
            "measured_operation_costs", "ignore_accuracy_guarantees", "sql_tables",
        ], help_heading = "Inputs")]
    plan: Option<PathBuf>,
    /// What the collector runs (`asap-collector --print-capabilities`):
    /// the views it can build in place of the data plane.
    #[arg(long, requires = "emit_collector_views", help_heading = "Collector")]
    collector_capabilities: Option<PathBuf>,
    /// Where to write the collector-views file the collector and the data
    /// plane (`--collector-views`) load.
    #[arg(long, requires = "collector_capabilities", help_heading = "Collector")]
    emit_collector_views: Option<PathBuf>,
    /// OTLP resource attributes, by their OTLP names, that are labels of
    /// every series of their resource (comma-separated), as Prometheus'
    /// `otlp.promote_resource_attributes`: written to the collector-views
    /// file, which the collector and the data plane's OTLP path both read.
    /// Without it, a resource gives only `job` (from `service.namespace`
    /// and `service.name`) and `instance` (from `service.instance.id`).
    #[arg(
        long,
        value_delimiter = ',',
        requires = "emit_collector_views",
        help_heading = "Collector"
    )]
    otlp_promote_resource_attributes: Vec<String>,
    /// Planner `DeploymentCapabilities` (JSON); defaults to what this
    /// backend's data plane executes and keeps.
    #[arg(long, help_heading = "Planning")]
    deployment_capabilities: Option<PathBuf>,
    /// Planner `CostInputs` (JSON): Stage 3's cost model, resource speed
    /// and measured operation costs; an omitted field takes the Planner's
    /// default.
    #[arg(long, help_heading = "Planning")]
    cost_inputs: Option<PathBuf>,
    /// Planner `MeasuredOperationCosts` (JSON) that Stage 3 costs operators
    /// from, in place of the cost inputs' table; by default every node is
    /// costed from the Planner's formulas.
    #[arg(long, help_heading = "Planning")]
    measured_operation_costs: Option<PathBuf>,
    /// Accept every query output regardless of its accuracy guarantee:
    /// candidates are compared on cost alone; executability checks still
    /// apply.
    #[arg(long, help_heading = "Planning")]
    ignore_accuracy_guarantees: bool,
    /// The tables a SQL workload reads (JSON): a list of `{"name",
    /// "time_column", "label_columns"}`, each a stored metric's samples.
    #[arg(long, help_heading = "Inputs")]
    sql_tables: Option<PathBuf>,
    /// Where to write the plan the data plane installs.
    #[arg(long, help_heading = "Outputs")]
    out: Option<PathBuf>,
    /// Where to write Stage 3's report of the selected plan: its cost and
    /// predicted resource usage, per node and per query.
    #[arg(long, help_heading = "Outputs")]
    report: Option<PathBuf>,
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> anyhow::Result<T> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let cli = Cli::parse();
    if let Some(Command::Parallelism(args)) = &cli.command {
        return parallelism(args);
    }
    let args = cli.args;
    let plan = match (&args.plan, &args.workload, &args.out) {
        (Some(path), _, _) => load_plan(path)?,
        (None, Some(workload), Some(out)) => plan(&args, workload, out)?,
        _ => anyhow::bail!("give --plan, or --workload and --out"),
    };
    if let (Some(capabilities), Some(out)) =
        (&args.collector_capabilities, &args.emit_collector_views)
    {
        let text = std::fs::read_to_string(capabilities)
            .with_context(|| format!("reading {}", capabilities.display()))?;
        let capabilities = CollectorCapabilities::from_json(&text)
            .with_context(|| format!("parsing {}", capabilities.display()))?;
        let (mut file, not_on_collector) = collector_sub_dag(&plan, &capabilities)?;
        file.promote_resource_attributes =
            asap_collector_contract::prometheus_labels::promoted_resource_attributes(
                &args.otlp_promote_resource_attributes,
            );
        // The data plane refuses views it cannot tell apart: check before
        // the collector gets the file.
        file.views_by_match_key().map_err(anyhow::Error::msg)?;
        let text = serde_json::to_string_pretty(&file)?;
        std::fs::write(out, text).with_context(|| format!("writing {}", out.display()))?;
        for (node, reason) in &not_on_collector {
            println!("not on the collector: node {node}: {reason:?}");
        }
        println!(
            "wrote {} (collector views {:?}, backend reads raw {:?})",
            out.display(),
            file.dag.roots,
            file.backend_reads_raw,
        );
    }
    Ok(())
}

/// Plans `workload` as the arguments say and writes the plan to `out`.
fn plan(args: &Args, workload: &Path, out: &Path) -> anyhow::Result<InstallablePlan> {
    let workload: PlanningWorkload = read_json(workload)?;
    let mut inputs = DeploymentInputs::default();
    if let Some(path) = &args.deployment_capabilities {
        // The file's fields over this backend's own capabilities: a field it
        // leaves out keeps the backend's value, not the Planner's default.
        let mut capabilities = serde_json::to_value(planner::backend_capabilities())?;
        let given: serde_json::Value = read_json(path)?;
        if let (Some(capabilities), Some(given)) = (capabilities.as_object_mut(), given.as_object())
        {
            capabilities.extend(given.clone());
        }
        inputs.deployment_capabilities = serde_json::from_value(capabilities)
            .with_context(|| format!("parsing {}", path.display()))?;
    }
    if let Some(path) = &args.cost_inputs {
        inputs.cost_inputs = read_json(path)?;
    }
    if let Some(path) = &args.measured_operation_costs {
        inputs.cost_inputs.measured_operation_costs = read_json(path)?;
    }
    inputs.ignore_accuracy_guarantees = args.ignore_accuracy_guarantees;
    if let Some(path) = &args.sql_tables {
        inputs.sql_tables = read_json(path)?;
    }
    let (plan, report) = plan_workload(&workload, &inputs)?;
    save_plan(&plan, out)?;
    if let Some(path) = &args.report {
        save_report(&report, path)?;
    }
    for fact in &report.assumed_data_facts {
        println!("assumed data fact: {fact:?}");
    }
    println!(
        "wrote {} ({} queries, {} nodes)",
        out.display(),
        plan.query_texts.len(),
        plan.dag.nodes.len()
    );
    Ok(plan)
}

/// `asapdb-cli parallelism`: the plan's parallelism plan for the given
/// threads, written as the viewer's text, JSON or HTML.
fn parallelism(args: &ParallelismArgs) -> anyhow::Result<()> {
    let plan = match (&args.plan, &args.workload) {
        (Some(path), _) => load_plan(path)?,
        (None, Some(path)) => plan_workload(&read_json(path)?, &DeploymentInputs::default())?.0,
        (None, None) => anyhow::bail!("give --plan or --workload"),
    };
    let cores = args.cores.unwrap_or_else(|| {
        std::thread::available_parallelism().map_or(1, |cores| cores.get() as u32)
    });
    let mut inputs = ParallelismInputs::defaults_for_cores(cores);
    inputs.ingest_shards = args.shards.unwrap_or(inputs.ingest_shards).max(1);
    inputs.close_time_workers = args
        .close_time_workers
        .unwrap_or(inputs.close_time_workers)
        .max(1);
    inputs.query_workers = args.query_workers.unwrap_or(inputs.query_workers).max(1);
    inputs.build_as_samples_arrive = args.build_as_samples_arrive;
    inputs.share_one_evaluation_results = !args.no_shared_results;
    let view = parallelism_view(&plan, &plan_parallelism(&plan, &inputs)?);
    let text = match args.format {
        ViewFormat::Text => view.to_text(),
        ViewFormat::TimelineText => view.timeline.to_text(),
        ViewFormat::Json => serde_json::to_string_pretty(&view)? + "\n",
        ViewFormat::Html => view.to_html(),
    };
    match &args.out {
        Some(out) => {
            std::fs::write(out, text).with_context(|| format!("writing {}", out.display()))?;
            eprintln!("wrote {}", out.display());
        }
        None => print!("{text}"),
    }
    Ok(())
}

// Shared with asapdb-server's test, which renders the CLI reference;
// no crate may depend on a binary crate.
#[cfg(test)]
#[path = "../../asapdb-server/src/cli_docs.rs"]
mod cli_docs;

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::Cli;

    /// docs/cli-reference/index.md's option tables for `asapdb-cli` and its
    /// subcommands are the ones clap's definition renders
    /// (`UPDATE_CLI_REFERENCE=1` rewrites them).
    #[test]
    fn cli_reference_matches_clap() {
        if let Err(problem) = crate::cli_docs::check_or_update(&Cli::command()) {
            panic!("{problem}");
        }
    }
}
