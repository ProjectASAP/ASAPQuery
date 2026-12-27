//! `asapdb-cli check`: whether the server starts with a command line, offline.

use asap_data_plane_server::server_args::ServerArgs;
use asap_data_plane_server::startup::check;

/// Check, without starting a server, whether `asapdb-server` starts with
/// these flags: the server's own flags, so its exact command line works
/// here. Runs the server's startup up to binding its ports (the flags'
/// conflicts, the listen addresses parsed, the `--ingest-file` options and
/// the file's header and first row, the plan and its workload, the
/// collector-views file and the ones saved in `--view-dir`, the view
/// directory, the install into both engines with the parallelism plan and
/// the dry run under `--run-memory-limit-bytes`), and exits non-zero with
/// the server's message when it would stop. It does not bind ports, contact
/// Prometheus, ClickHouse or the raw store, write the view directory, or
/// read `--ingest-file` past its first row.
#[derive(clap::Args, Debug)]
pub struct CheckArgs {
    #[command(flatten)]
    pub server: ServerArgs,
}

/// `asapdb-cli check`: runs the server's startup and prints the plan it
/// installed; the server's error when it would stop.
pub fn run(args: &CheckArgs) -> anyhow::Result<()> {
    let checked = check(&args.server)?;
    println!(
        "ok: the server starts with plan {} ({} queries)",
        checked.plan_id,
        checked.queries.len()
    );
    for query in &checked.queries {
        println!("  {query}");
    }
    Ok(())
}
