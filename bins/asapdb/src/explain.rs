//! `asapdb explain`: how the engines run a plan, as the parallelism
//! viewer's text, JSON or HTML.

use std::path::PathBuf;

use anyhow::Context;
use asap_data_plane_server::engine::{PrecomputeMode, ServerThreads};
use asap_data_plane_server::planning::load_plan;
use asap_planner::{parallelism_view, plan_parallelism, ParallelismInputs};
use clap::ValueEnum;

use crate::server_args::SettingsArgs;

/// Print how the engines run a plan: each task (node parallelism), its
/// data parallelism, merge points and build timing, as text, a text
/// timeline (the tasks on their threads over schematic time), JSON
/// (`asapdb-parallelism/v1`) or one HTML page that opens offline.
/// The threads are those of the `threads` settings, or the server's defaults
/// on `--cores` cores.
#[derive(clap::Args, Debug)]
pub struct ExplainArgs {
    /// The plan file (`asapdb plan --out`).
    #[arg(long, help_heading = "Input")]
    pub plan: PathBuf,
    /// The cores the server's default thread counts are taken from
    /// (default: this host's).
    #[arg(long, help_heading = "Settings")]
    pub cores: Option<u32>,
    #[command(flatten)]
    pub settings: SettingsArgs,
    /// Output format.
    #[arg(long, value_enum, default_value_t = ViewFormat::Text, help_heading = "Output")]
    pub format: ViewFormat,
    /// Where to write the output (default: standard output).
    #[arg(short, long, help_heading = "Output")]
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

/// `asapdb explain`: the plan's parallelism plan for the given
/// threads, written as the viewer's text, JSON or HTML.
pub fn run(args: &ExplainArgs) -> anyhow::Result<()> {
    let plan = load_plan(&args.plan)?;
    let cores = args.cores.unwrap_or_else(|| {
        std::thread::available_parallelism().map_or(1, |cores| cores.get() as u32)
    });
    // The server's default pools on `cores`, under the settings given.
    let defaults = ServerThreads::defaults_for_cores(cores);
    let settings = args.settings.settings()?;
    settings.validate()?;
    let threads = &settings.threads;
    let inputs = ParallelismInputs {
        ingest_shards: threads.ingest.unwrap_or(defaults.ingest).max(1),
        close_time_workers: threads.precompute.unwrap_or(defaults.close_time).max(1),
        build_as_samples_arrive: settings.precompute.mode == PrecomputeMode::Push,
        source_views: Default::default(),
        query_workers: threads.query.unwrap_or(defaults.query).max(1),
        share_one_evaluation_results: settings.query.shared_results,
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
