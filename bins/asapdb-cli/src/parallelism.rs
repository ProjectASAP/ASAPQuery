//! `asapdb-cli parallelism`: how the engines run a plan, as the parallelism
//! viewer's text, JSON or HTML.

use std::path::PathBuf;

use anyhow::Context;
use asap_data_plane_server::engine::ServerThreads;
use asap_data_plane_server::planning::{load_plan, plan_workload, DeploymentInputs};
use asap_planner::{parallelism_view, plan_parallelism, ParallelismInputs};
use clap::ValueEnum;

use crate::read_json;

/// Print how the engines run a plan: each task (node parallelism), its
/// data parallelism, merge points and build timing, as text, a text
/// timeline (the tasks on their threads over schematic time), JSON
/// (`asapdb-parallelism/v1`) or one HTML page that opens offline.
/// Without thread flags, the server's defaults on `--cores` cores.
#[derive(clap::Args, Debug)]
pub struct ParallelismArgs {
    /// A plan file (`asapdb-cli plan --out`).
    #[arg(
        long,
        required_unless_present = "workload",
        conflicts_with = "workload",
        help_heading = "Input"
    )]
    pub plan: Option<PathBuf>,
    /// A Planner `PlanningWorkload` (JSON), planned with this backend's
    /// default deployment inputs, in place of `--plan`.
    #[arg(long, help_heading = "Input")]
    pub workload: Option<PathBuf>,
    /// The cores the server's default thread counts are taken from
    /// (default: this host's).
    #[arg(long, help_heading = "Threads")]
    pub cores: Option<u32>,
    /// Ingest shards (the server's `--ingest-threads`; default a quarter of
    /// the cores, at least 1).
    #[arg(long, help_heading = "Threads")]
    pub shards: Option<u32>,
    /// Close-time workers (the server's `--precompute-threads`; default a
    /// quarter of the cores, 1 to 4).
    #[arg(long, help_heading = "Threads")]
    pub close_time_workers: Option<u32>,
    /// Query workers (the server's `--query-threads`; default one per core).
    #[arg(long, help_heading = "Threads")]
    pub query_workers: Option<u32>,
    /// Whether a task may be built as samples arrive (the server's
    /// `--precompute-mode push`, its default); `false` builds every task
    /// when its window closes.
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true",
        action = clap::ArgAction::Set, help_heading = "Threads")]
    pub build_as_samples_arrive: bool,
    /// Compute a query-time OneEvaluation node in every query's run (the
    /// server's `--no-shared-results`).
    #[arg(long, help_heading = "Threads")]
    pub no_shared_results: bool,
    /// The most views one ingest task computes (the server's
    /// `--max-views-per-task`; default no limit).
    #[arg(long, help_heading = "Threads")]
    pub max_views_per_task: Option<std::num::NonZeroU32>,
    /// Output format.
    #[arg(long, value_enum, default_value_t = ViewFormat::Text, help_heading = "Output")]
    pub format: ViewFormat,
    /// Where to write the output (default: standard output).
    #[arg(long, help_heading = "Output")]
    pub out: Option<PathBuf>,
}

/// The parallelism viewer's output formats.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum ViewFormat {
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

/// `asapdb-cli parallelism`: the plan's parallelism plan for the given
/// threads, written as the viewer's text, JSON or HTML.
pub fn run(args: &ParallelismArgs) -> anyhow::Result<()> {
    let plan = match (&args.plan, &args.workload) {
        (Some(path), _) => load_plan(path)?,
        (None, Some(path)) => plan_workload(&read_json(path)?, &DeploymentInputs::default())?.0,
        (None, None) => anyhow::bail!("give --plan or --workload"),
    };
    let cores = args.cores.unwrap_or_else(|| {
        std::thread::available_parallelism().map_or(1, |cores| cores.get() as u32)
    });
    // The server's default pools on `cores`, under the thread flags given.
    let defaults = ServerThreads::defaults_for_cores(cores);
    let inputs = ParallelismInputs {
        ingest_shards: args.shards.unwrap_or(defaults.ingest).max(1),
        close_time_workers: args
            .close_time_workers
            .unwrap_or(defaults.close_time)
            .max(1),
        build_as_samples_arrive: args.build_as_samples_arrive,
        source_views: Default::default(),
        query_workers: args.query_workers.unwrap_or(defaults.query).max(1),
        share_one_evaluation_results: !args.no_shared_results,
        max_views_per_task: args.max_views_per_task,
    };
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
