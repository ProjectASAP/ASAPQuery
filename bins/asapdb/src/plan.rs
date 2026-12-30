//! `asapdb plan`: plan a workload into the plan file the server installs,
//! with Stage 3's report; or write a plan's collector views.

use std::path::{Path, PathBuf};

use anyhow::Context;
use asap_collector_contract::views_file::CollectorViewsFile;
use asap_data_plane_server::planning::{
    load_plan, plan_summary, plan_workload, save_plan, save_report,
};
use asap_data_plane_server::startup::{check, InputFiles};
use asap_planner::{assign_to_source, InstallablePlan, SourceAssignment, SourceCapabilities};

use crate::server_args::SettingsArgs;

/// Plan a workload and print a summary: the views the server would keep, how
/// it would answer each query, the predicted cost, and what the planner had
/// to assume about the data. `--out` also writes the plan. With
/// `--collector-capabilities`, write the part of the plan the collector runs
/// (`--collector-views`), of this plan or of one saved before
/// (`--from-plan`).
#[derive(clap::Args, Debug)]
pub struct PlanArgs {
    /// The workload file (JSON): the queries to answer and what is known
    /// about the data.
    #[arg(long, required_unless_present = "from_plan", help_heading = "Inputs")]
    pub workload: Option<PathBuf>,
    /// A plan this command wrote before, in place of planning `--workload`:
    /// only its collector views are written.
    #[arg(
        long,
        requires = "collector_capabilities",
        conflicts_with_all = [
            "workload", "out", "report", "config", "set", "deployment_capabilities", "cost_inputs",
            "measured_operation_costs", "ignore_accuracy_guarantees", "sql_tables",
        ], help_heading = "Inputs")]
    pub from_plan: Option<PathBuf>,
    /// What the collector runs (`asap-collector --print-capabilities`):
    /// the views it can build in place of the data plane.
    #[arg(long, requires = "collector_views", help_heading = "Collector")]
    pub collector_capabilities: Option<PathBuf>,
    /// Where to write the collector-views file the collector and the data
    /// plane (`--collector-views`) load.
    #[arg(long, requires = "collector_capabilities", help_heading = "Collector")]
    pub collector_views: Option<PathBuf>,
    /// OTLP resource attributes, by their OTLP names, that are labels of
    /// every series of their resource (comma-separated), as Prometheus'
    /// `otlp.promote_resource_attributes`: written to the collector-views
    /// file, which the collector and the data plane's OTLP path both read.
    /// Without it, a resource gives only `job` (from `service.namespace`
    /// and `service.name`) and `instance` (from `service.instance.id`).
    #[arg(
        long,
        value_delimiter = ',',
        requires = "collector_views",
        help_heading = "Collector"
    )]
    pub otlp_promote_resource_attributes: Vec<String>,
    #[command(flatten)]
    pub settings: SettingsArgs,
    /// The deployment capabilities (`planning.deployment_capabilities`).
    #[arg(long, value_name = "FILE", help_heading = "Settings")]
    pub deployment_capabilities: Option<PathBuf>,
    /// The cost inputs (`planning.cost_inputs`).
    #[arg(long, value_name = "FILE", help_heading = "Settings")]
    pub cost_inputs: Option<PathBuf>,
    /// The measured cost of each operation
    /// (`planning.measured_operation_costs`).
    #[arg(long, value_name = "FILE", help_heading = "Settings")]
    pub measured_operation_costs: Option<PathBuf>,
    /// Compare plans on cost alone (`planning.ignore_accuracy_guarantees`).
    #[arg(long, help_heading = "Settings")]
    pub ignore_accuracy_guarantees: bool,
    /// The tables a SQL workload reads (`planning.sql_tables`).
    #[arg(long, value_name = "FILE", help_heading = "Settings")]
    pub sql_tables: Option<PathBuf>,
    /// Where to write the plan, which `asapdb serve --plan` runs.
    #[arg(short, long, help_heading = "Outputs")]
    pub out: Option<PathBuf>,
    /// Where to write Stage 3's report of the selected plan: its cost and
    /// predicted resource usage, per node and per query.
    #[arg(long, help_heading = "Outputs")]
    pub report: Option<PathBuf>,
}

/// `asapdb plan`: plans `--workload` (or reads `--from-plan`), then writes
/// the collector views when asked.
pub fn run(args: &PlanArgs) -> anyhow::Result<()> {
    let plan = match (&args.from_plan, &args.workload) {
        (Some(path), _) => load_plan(path)?,
        (None, Some(workload)) => plan(args, workload)?,
        (None, None) => unreachable!("clap requires --workload without --from-plan"),
    };
    if let (Some(capabilities), Some(out)) = (&args.collector_capabilities, &args.collector_views) {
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

/// Plans `workload` as the arguments say, prints the plan's summary and
/// writes the files asked for.
fn plan(args: &PlanArgs, workload: &Path) -> anyhow::Result<InstallablePlan> {
    let mut settings = args.settings.settings()?;
    let planning = &mut settings.planning;
    for (setting, flag) in [
        (
            &mut planning.deployment_capabilities,
            &args.deployment_capabilities,
        ),
        (&mut planning.cost_inputs, &args.cost_inputs),
        (
            &mut planning.measured_operation_costs,
            &args.measured_operation_costs,
        ),
        (&mut planning.sql_tables, &args.sql_tables),
    ] {
        if flag.is_some() {
            setting.clone_from(flag);
        }
    }
    planning.ignore_accuracy_guarantees |= args.ignore_accuracy_guarantees;
    let files = InputFiles {
        workload: Some(workload.to_owned()),
        ..InputFiles::default()
    };
    let inputs = check(settings, files)?;
    let inputs = inputs.workload.expect("a workload file was given");
    let (plan, report) = plan_workload(&inputs.workload, &inputs.planning)?;
    print!("{}", plan_summary(&plan, &report)?);
    if let Some(out) = &args.out {
        save_plan(&plan, out)?;
        println!("\nwrote {}", out.display());
    }
    if let Some(path) = &args.report {
        save_report(&report, path)?;
    }
    Ok(plan)
}
