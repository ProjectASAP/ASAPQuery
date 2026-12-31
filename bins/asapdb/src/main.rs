//! AsapDB's command line, one subcommand per task. Offline: `check`
//! validates a configuration, `plan` plans a workload, `explain` shows how
//! a plan runs. `serve` runs a server; `status` and `query` talk to a
//! running one over its HTTP API only.

mod check;
#[cfg(test)]
mod cli_docs;
mod connection;
mod explain;
mod plan;
mod query;
mod serve;
mod server_args;
mod status;

use std::process::ExitCode;

use clap::{Parser, Subcommand};

/// jemalloc, for `serve`: Remote Write decoding and query runs allocate many
/// small, short-lived objects across threads.
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// jemalloc's options, read when it starts (`_RJEM_MALLOC_CONF` in the
/// environment still overrides them): background threads return freed
/// pages within about a second (`dirty_decay_ms`) and skip the muzzy
/// stage, and at most 8 arenas hold them. With the defaults (4 arenas per
/// core, 10 s decay) a data plane answering a dashboard kept 300–450 MiB
/// of freed pages resident at 10k series per metric.
#[allow(non_upper_case_globals)]
#[export_name = "_rjem_malloc_conf"]
static malloc_conf: &[u8] =
    b"background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0,narenas:8\0";

/// The package version and the git commit built, from `build.rs`.
const VERSION: &str = env!("ASAPDB_VERSION");

/// AsapDB answers the queries of a workload from views that it computes ahead
/// of time.
#[derive(Parser, Debug)]
#[command(name = "asapdb", version = VERSION)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

// The command is parsed once.
#[allow(clippy::large_enum_variant)]
#[derive(Subcommand, Debug)]
enum Command {
    /// Run a server.
    Serve(serve::ServeArgs),
    /// Check that a server's files and settings are valid.
    Check(check::CheckArgs),
    /// Plan a workload.
    Plan(plan::PlanArgs),
    /// Show which threads run each part of a plan, and when.
    Explain(explain::ExplainArgs),
    /// Show the state of a server.
    Status(status::StatusArgs),
    /// Send one query to a server.
    Query(query::QueryArgs),
}

/// Exits 1 with the command's error, 2 (clap) on a usage error; `status`
/// has a code per state.
fn main() -> anyhow::Result<ExitCode> {
    let command = Cli::parse().command;
    // The server's log is its output; any other command prints a result.
    if !matches!(command, Command::Serve(_)) {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_writer(std::io::stderr)
            .init();
    }
    match command {
        Command::Serve(args) => serve::run(&args)?,
        Command::Check(args) => check::run(&args)?,
        Command::Plan(args) => plan::run(&args)?,
        Command::Explain(args) => explain::run(&args)?,
        Command::Status(args) => return block_on(status::run(&args)),
        Command::Query(args) => block_on(query::run(&args))?,
    }
    Ok(ExitCode::SUCCESS)
}

/// Runs a client subcommand's `future` to its end.
fn block_on<T>(future: impl std::future::Future<Output = anyhow::Result<T>>) -> anyhow::Result<T> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(future)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use clap::error::ErrorKind;
    use clap::CommandFactory;

    use super::*;

    /// docs/cli-reference/index.md's option tables are the ones clap's
    /// definition renders (`UPDATE_CLI_REFERENCE=1` rewrites them).
    #[test]
    fn cli_reference_matches_clap() {
        if let Err(problem) = crate::cli_docs::check_or_update(&Cli::command()) {
            panic!("{problem}");
        }
    }

    /// Every input has a named flag: no command takes a positional argument.
    #[test]
    fn no_command_takes_a_positional_argument() {
        for command in Cli::command().get_subcommands() {
            assert_eq!(command.get_positionals().count(), 0, "{command}");
        }
    }

    fn parse(args: &[&str]) -> Result<Command, clap::Error> {
        Cli::try_parse_from(std::iter::once("asapdb").chain(args.iter().copied()))
            .map(|cli| cli.command)
    }

    fn refusal(args: &[&str]) -> ErrorKind {
        parse(args).unwrap_err().kind()
    }

    /// `plan` takes a workload, or with `--from-plan` a plan it only writes
    /// the collector views of.
    #[test]
    fn plan_takes_a_workload_or_an_earlier_plan() {
        let from_plan = [
            "plan",
            "--from-plan",
            "plan.json",
            "--collector-capabilities",
            "caps.json",
            "--collector-views",
            "cv.json",
            "--otlp-promote-resource-attributes",
            "a,b",
        ];
        let Command::Plan(args) = parse(&from_plan).unwrap() else {
            panic!("not plan")
        };
        assert_eq!(args.from_plan, Some(PathBuf::from("plan.json")));
        assert_eq!(args.otlp_promote_resource_attributes, ["a", "b"]);

        assert!(parse(&["plan", "--workload", "w.json"]).is_ok());
        assert_eq!(refusal(&["plan"]), ErrorKind::MissingRequiredArgument);
        assert_eq!(
            refusal(&["plan", "--from-plan", "p.json"]),
            ErrorKind::MissingRequiredArgument
        );
        for more in [["--workload", "w.json"], ["-o", "o.json"]] {
            assert_eq!(
                refusal(&[&from_plan[..], &more].concat()),
                ErrorKind::ArgumentConflict,
                "{more:?}"
            );
        }
    }

    /// `serve` takes exactly one of a workload and a plan, `check` at least
    /// one file.
    #[test]
    fn serve_and_check_need_their_inputs() {
        assert_eq!(refusal(&["serve"]), ErrorKind::MissingRequiredArgument);
        let both = ["--workload", "w.json", "--plan", "p.json"];
        for command in ["serve", "check"] {
            assert_eq!(
                refusal(&[&[command], &both[..]].concat()),
                ErrorKind::ArgumentConflict
            );
        }
        assert_eq!(
            refusal(&["check", "--set", "threads.ingest=1"]),
            ErrorKind::MissingRequiredArgument
        );
        assert!(parse(&["check", "--config", "asapdb.yaml"]).is_ok());
        assert_eq!(
            refusal(&["check", "--config", "asapdb.yaml", "--set", "threads"]),
            ErrorKind::ValueValidation
        );
    }

    /// A range query needs its start, end and step, and has no `--time`.
    #[test]
    fn query_takes_a_time_or_a_range() {
        let range = ["query", "--query-string", "up", "--start", "0"];
        assert_eq!(refusal(&range), ErrorKind::MissingRequiredArgument);
        assert!(parse(&[&range[..], &["--end", "60", "--step", "15s"]].concat()).is_ok());
        assert_eq!(
            refusal(&[&range[..], &["--time", "1"]].concat()),
            ErrorKind::ArgumentConflict
        );
        assert_eq!(refusal(&["query"]), ErrorKind::MissingRequiredArgument);
    }
}
