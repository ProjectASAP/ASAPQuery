//! `asapdb-cli plan`: plan a workload into the plan file the server installs,
//! with Stage 3's report; or write a plan's collector views.

use std::path::{Path, PathBuf};

use anyhow::Context;
use asap_collector_contract::views_file::CollectorViewsFile;
use asap_data_plane_server::planning::{
    load_plan, plan_workload, save_plan, save_report, DeploymentInputs,
};
use asap_planner::{
    assign_to_source, InstallablePlan, MeasuredSketchAccuracy, PlanningWorkload, SourceAssignment,
    SourceCapabilities,
};

use crate::read_json;

/// Plan a workload with ASAPPlanner and write the selected plan; or, with
/// `--plan`, read a plan written before. With `--collector-capabilities`,
/// also write the part of the plan the collector runs
/// (`--emit-collector-views`).
#[derive(clap::Args, Debug)]
pub struct PlanArgs {
    /// Planner `PlanningWorkload` (JSON).
    #[arg(
        long,
        required_unless_present = "plan",
        requires = "out",
        help_heading = "Inputs"
    )]
    pub workload: Option<PathBuf>,
    /// A plan this command wrote before, in place of planning `--workload`:
    /// only its collector views are written.
    #[arg(
        long,
        requires = "collector_capabilities",
        conflicts_with_all = [
            "workload", "out", "report", "deployment_capabilities", "cost_inputs",
            "measured_operation_costs", "measured_accuracy", "ignore_accuracy_guarantees", "sql_tables",
        ], help_heading = "Inputs")]
    pub plan: Option<PathBuf>,
    /// What the collector runs (`asap-collector --print-capabilities`):
    /// the views it can build in place of the data plane.
    #[arg(long, requires = "emit_collector_views", help_heading = "Collector")]
    pub collector_capabilities: Option<PathBuf>,
    /// Where to write the collector-views file the collector and the data
    /// plane (`--collector-views`) load.
    #[arg(long, requires = "collector_capabilities", help_heading = "Collector")]
    pub emit_collector_views: Option<PathBuf>,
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
    pub otlp_promote_resource_attributes: Vec<String>,
    /// Planner `DeploymentCapabilities` (JSON); defaults to what this
    /// backend's data plane executes and keeps.
    #[arg(long, help_heading = "Planning")]
    pub deployment_capabilities: Option<PathBuf>,
    /// Planner `CostInputs` (JSON): Stage 3's cost model, resource speed
    /// and measured operation costs; an omitted field takes the Planner's
    /// default.
    #[arg(long, help_heading = "Planning")]
    pub cost_inputs: Option<PathBuf>,
    /// Planner `MeasuredOperationCosts` (JSON) that Stage 3 costs operators
    /// from, in place of the cost inputs' table; by default every node is
    /// costed from the Planner's formulas.
    #[arg(long, help_heading = "Planning")]
    pub measured_operation_costs: Option<PathBuf>,
    /// Planner `MeasuredSketchAccuracy` (JSON): errors measured on the
    /// executor's own sketches, which the Planner reads before a sketch's
    /// theoretical guarantee; repeat it to join tables. HLL's and UnivMon's
    /// tables are in `crates/core/planner/asap-accuracy/measured/`.
    #[arg(long, help_heading = "Planning")]
    pub measured_accuracy: Vec<PathBuf>,
    /// Accept every query output regardless of its accuracy guarantee:
    /// candidates are compared on cost alone; executability checks still
    /// apply.
    #[arg(long, help_heading = "Planning")]
    pub ignore_accuracy_guarantees: bool,
    /// The tables a SQL workload reads (JSON): a list of `{"name",
    /// "time_column", "label_columns"}`, each a stored metric's samples.
    #[arg(long, help_heading = "Inputs")]
    pub sql_tables: Option<PathBuf>,
    /// Where to write the plan the data plane installs.
    #[arg(long, help_heading = "Outputs")]
    pub out: Option<PathBuf>,
    /// Where to write Stage 3's report of the selected plan: its cost and
    /// predicted resource usage, per node and per query.
    #[arg(long, help_heading = "Outputs")]
    pub report: Option<PathBuf>,
}

/// `asapdb-cli plan`: plans `--workload` into `--out` (or reads `--plan`),
/// then writes the collector views when asked.
pub fn run(args: &PlanArgs) -> anyhow::Result<()> {
    let plan = match (&args.plan, &args.workload, &args.out) {
        (Some(path), _, _) => load_plan(path)?,
        (None, Some(workload), Some(out)) => plan(args, workload, out)?,
        _ => anyhow::bail!("give --plan, or --workload and --out"),
    };
    if let (Some(capabilities), Some(out)) =
        (&args.collector_capabilities, &args.emit_collector_views)
    {
        let text = std::fs::read_to_string(capabilities)
            .with_context(|| format!("reading {}", capabilities.display()))?;
        // The collector's capabilities, read as the planner's source
        // capabilities (the same JSON).
        let capabilities = SourceCapabilities::from_json(&text)
            .with_context(|| format!("parsing {}", capabilities.display()))?;
        // The planner's source phase on the selected plan.
        let SourceAssignment {
            dag,
            backend_reads_raw,
            not_assigned,
        } = assign_to_source(&plan, &capabilities)?;
        let file = CollectorViewsFile::new(
            &plan,
            dag,
            backend_reads_raw,
            &capabilities,
            &args.otlp_promote_resource_attributes,
        );
        // The data plane refuses views it cannot tell apart: check before
        // the collector gets the file.
        file.views_by_match_key().map_err(anyhow::Error::msg)?;
        let text = serde_json::to_string_pretty(&file)?;
        std::fs::write(out, text).with_context(|| format!("writing {}", out.display()))?;
        for (node, reason) in &not_assigned {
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
fn plan(args: &PlanArgs, workload: &Path, out: &Path) -> anyhow::Result<InstallablePlan> {
    let workload: PlanningWorkload = read_json(workload)?;
    let mut inputs = DeploymentInputs::default();
    if let Some(path) = &args.deployment_capabilities {
        // The file's fields over this backend's own capabilities: a field it
        // leaves out keeps the backend's value, not the Planner's default.
        let mut capabilities =
            serde_json::to_value(asap_data_plane_server::planning::backend_capabilities())?;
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
    for path in &args.measured_accuracy {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let invalid = || format!("measured accuracy {}", path.display());
        let table = MeasuredSketchAccuracy::from_json(&text)
            .map_err(anyhow::Error::msg)
            .with_context(invalid)?;
        inputs.measured_accuracy.entries.extend(table.entries);
        inputs
            .measured_accuracy
            .validate()
            .map_err(|e| anyhow::anyhow!("{e:?}"))
            .with_context(invalid)?;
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
