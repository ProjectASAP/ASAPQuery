//! `asapdb explain`: how the engines run a plan, as the parallelism
//! viewer's text, JSON or HTML.

use std::path::PathBuf;

use anyhow::Context;
use asap_data_plane_server::planning::load_plan;
use asap_planner::{parallelism_view, plan_parallelism};
use clap::ValueEnum;

use crate::server_args::SettingsArgs;

/// Show which threads run each part of a plan, and when. Use it before you
/// change the `threads` settings or choose a machine: it shows what can run at
/// the same time and what has to wait. AsapDB splits a plan into tasks. Several
/// tasks can run at the same time, and one task can be split into copies that
/// each work on a part of the data. The number of threads comes from the
/// `threads` settings, or by default from the number of cores. To see which
/// views answer each query, use `asapdb plan`.
#[derive(clap::Args, Debug)]
pub struct ExplainArgs {
    /// The plan file that `asapdb plan --out` wrote.
    #[arg(long, help_heading = "Input")]
    pub plan: PathBuf,
    /// How many CPU cores the server has. The default numbers of threads depend
    /// on it. Default: the cores of this machine.
    #[arg(long, help_heading = "Settings")]
    pub cores: Option<u32>,
    #[command(flatten)]
    pub settings: SettingsArgs,
    /// What to print.
    #[arg(long, value_enum, default_value_t = ViewFormat::Text, help_heading = "Output")]
    pub format: ViewFormat,
    /// The file to write to. Default: standard output.
    #[arg(short, long, help_heading = "Output")]
    pub out: Option<PathBuf>,
}

/// The parallelism viewer's output formats.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum ViewFormat {
    /// The tasks and their steps, as text.
    Text,
    /// A timeline as text: what each thread does while a few windows pass. It
    /// shows the order of the work, not measured times.
    TimelineText,
    /// All of it as JSON (`asapdb-parallelism/v1`).
    Json,
    /// The tasks and the timeline as one HTML page, which opens without a
    /// network.
    Html,
}

/// `asapdb explain`: the plan's parallelism plan for the given
/// threads, written as the viewer's text, JSON or HTML.
pub fn run(args: &ExplainArgs) -> anyhow::Result<()> {
    let plan = load_plan(&args.plan)?;
    let cores = args.cores.unwrap_or_else(|| {
        std::thread::available_parallelism().map_or(1, |cores| cores.get() as u32)
    });
    let settings = args.settings.settings()?;
    settings.validate()?;
    let threads = settings.threads_on(cores);
    // Beside the view, whose names are the engines'.
    eprintln!(
        "threads.ingest: {}, threads.precompute: {}, threads.query: {}",
        threads.ingest, threads.precompute, threads.query
    );
    let inputs = settings.parallelism_inputs(cores);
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
