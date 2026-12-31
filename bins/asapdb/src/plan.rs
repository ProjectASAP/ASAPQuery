//! `asapdb plan`: plan a workload into the plan file the server installs,
//! with the report of its cost; or write a plan's collector views.

use std::path::{Path, PathBuf};

use anyhow::Context;
use asap_collector_contract::views_file::CollectorViewsFile;
use asap_data_plane_server::planning::{
    load_plan, plan_summary, plan_workload, save_plan, save_report,
};
use asap_data_plane_server::startup::{check, PlanSource, PlanSourceFile};
use asap_planner::{
    assign_to_source, InstallablePlan, NotAssigned, SourceAssignment, SourceCapabilities,
};

use crate::server_args::SettingsArgs;

/// Plan a workload and print a summary: the views that the server would keep,
/// how it would answer each query, the predicted cost, and what the planner had
/// to assume about the data. `--out` also writes the plan to a file. With
/// `--collector-capabilities`, `plan` also writes the part of the plan that a
/// collector computes, for the workload or for a plan saved earlier
/// (`--from-plan`).
#[derive(clap::Args, Debug)]
pub struct PlanArgs {
    /// The workload file (JSON): the queries that AsapDB must answer, and what
    /// you know about the data.
    #[arg(long, required_unless_present = "from_plan", help_heading = "Inputs")]
    pub workload: Option<PathBuf>,
    /// Do not plan anything. Instead, read this plan file, which `asapdb plan
    /// --out` wrote, and write only the part of the plan that the collector
    /// computes.
    #[arg(
        long,
        requires = "collector_capabilities",
        conflicts_with_all = [
            "workload", "out", "cost_report", "config", "set", "deployment_capabilities", "cost_inputs",
            "ignore_accuracy_guarantees", "sql_tables",
        ], help_heading = "Inputs")]
    pub from_plan: Option<PathBuf>,
    /// A file that says which views the collector can compute. `asap-collector
    /// --print-capabilities` writes it.
    #[arg(long, requires = "collector_views", help_heading = "Collector")]
    pub collector_capabilities: Option<PathBuf>,
    /// Where to write the file that says which views the collector computes.
    /// Give this file to the collector and to `asapdb serve`, whose flag
    /// `--collector-views` reads it.
    #[arg(long, requires = "collector_capabilities", help_heading = "Collector")]
    pub collector_views: Option<PathBuf>,
    /// An OpenTelemetry sender describes itself with resource attributes, such
    /// as `service.name` or `k8s.namespace.name`. The attributes that you list
    /// here, separated by commas, become labels of every series, as with the
    /// setting `promote_resource_attributes` of an `otlp` data source, which
    /// `plan` does not read. `plan` writes the list to the `--collector-views`
    /// file, so that the collector and the server use the same labels.
    #[arg(
        long,
        value_delimiter = ',',
        requires = "collector_views",
        help_heading = "Collector"
    )]
    pub otlp_promote_resource_attributes: Vec<String>,
    #[command(flatten)]
    pub settings: SettingsArgs,
    /// Limit what the planner may choose. This file says whether it may use raw
    /// samples, and which kinds of sketches, which are small summaries that
    /// give approximate answers (the setting
    /// `planning.deployment_capabilities`).
    #[arg(long, value_name = "FILE", help_heading = "Settings")]
    pub deployment_capabilities: Option<PathBuf>,
    /// A file with the numbers by which the planner compares plans: the price
    /// of CPU work, memory and disk, the speed of the machine, and the measured
    /// time of each operation (the setting `planning.cost_inputs`).
    #[arg(long, value_name = "FILE", help_heading = "Settings")]
    pub cost_inputs: Option<PathBuf>,
    /// Take the cheapest plan, even if it is not proven to meet the accuracy
    /// targets (the setting `planning.ignore_accuracy_guarantees`).
    #[arg(long, help_heading = "Settings")]
    pub ignore_accuracy_guarantees: bool,
    /// A file with the tables that the SQL queries read. A workload with SQL
    /// queries needs it (the setting `planning.sql_tables`).
    #[arg(long, value_name = "FILE", help_heading = "Settings")]
    pub sql_tables: Option<PathBuf>,
    /// Where to write the plan. `asapdb serve --plan` reads this file.
    #[arg(short, long, help_heading = "Outputs")]
    pub out: Option<PathBuf>,
    /// Where to write the predicted cost of the plan (JSON): its CPU, memory
    /// and disk, for each step and each query.
    #[arg(long, help_heading = "Outputs")]
    pub cost_report: Option<PathBuf>,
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
            println!(
                "computed by the server, not by the collector: view {node}: {}",
                why_not_on_collector(reason)
            );
        }
        println!(
            "wrote {}\n  views the collector computes: {:?}\n  metrics whose samples the server needs: {:?}",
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
        (&mut planning.sql_tables, &args.sql_tables),
    ] {
        if flag.is_some() {
            setting.clone_from(flag);
        }
    }
    planning.ignore_accuracy_guarantees |= args.ignore_accuracy_guarantees;
    let inputs = check(settings, Some(PlanSourceFile::Workload(workload)), None)?;
    let Some(PlanSource::Workload(to_plan)) = inputs.plan_source else {
        unreachable!("a workload file was given");
    };
    let (plan, report) = plan_workload(&to_plan.workload, &to_plan.planning)?;
    print!("{}", plan_summary(&plan, &report)?);
    if let Some(out) = &args.out {
        save_plan(&plan, out)?;
        println!("\nwrote {}", out.display());
    }
    if let Some(path) = &args.cost_report {
        save_report(&report, path)?;
    }
    Ok(plan)
}

/// Why the collector does not compute a view, for the user.
fn why_not_on_collector(reason: &NotAssigned) -> String {
    match reason {
        NotAssigned::NotInCapabilities(what) => format!("the collector cannot compute it ({what})"),
        NotAssigned::InputNotAssigned => "the server computes data that it needs".to_string(),
        NotAssigned::NotAtIngestion => "it is computed when a query runs".to_string(),
        NotAssigned::NotLocalToPartition => {
            "it needs the samples of all collectors together".to_string()
        }
        NotAssigned::RootNotAView => "its result is not a stored view".to_string(),
        NotAssigned::OrderSensitive => "it depends on the order of the samples".to_string(),
    }
}
