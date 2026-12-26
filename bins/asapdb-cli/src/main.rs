//! The backend's command line. Offline: plan a workload (`plan`), show how
//! the engines run a plan (`parallelism`), and check whether the server
//! starts with a command line (`check`). Against a running server, over its
//! HTTP API only: run a query (`query`), send a file's samples (`import`),
//! and read its status (`status`).

mod check;
mod connection;
mod import;
mod parallelism;
mod plan;
mod query;
mod status;

use std::path::Path;

use anyhow::Context;
use clap::{Parser, Subcommand};

/// The backend's command line.
#[derive(Parser, Debug)]
#[command(name = "asapdb-cli")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

// `Check` holds the server's whole flag set; the command is parsed once.
#[allow(clippy::large_enum_variant)]
#[derive(Subcommand, Debug)]
enum Command {
    /// Plan a workload into the plan file the server installs (with Stage
    /// 3's report), or write a plan's collector views.
    Plan(plan::PlanArgs),
    /// Print how the engines run a plan: each task, its data parallelism,
    /// merge points and build timing.
    Parallelism(parallelism::ParallelismArgs),
    /// Check, without starting a server, whether the server starts with
    /// these flags (the server's own); exits non-zero with the server's
    /// message when it would stop.
    Check(check::CheckArgs),
    /// Run a PromQL (or SQL) query on a running server and print its
    /// answer as a table, or the server's raw response.
    Query(query::QueryArgs),
    /// Send a CSV or JSON-lines file's samples to a running server over
    /// Remote Write, and count what the server did with them.
    Import(import::ImportArgs),
    /// Print a running server's installed plan, watermark, precompute
    /// backlog, samples by outcome and raw data held.
    Status(status::StatusArgs),
}

/// The JSON file at `path`, parsed as a `T`.
fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> anyhow::Result<T> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    match Cli::parse().command {
        Command::Plan(args) => plan::run(&args),
        Command::Parallelism(args) => parallelism::run(&args),
        Command::Check(args) => check::run(&args),
        Command::Query(args) => block_on(query::run(&args)),
        Command::Import(args) => block_on(import::run(&args)),
        Command::Status(args) => block_on(status::run(&args)),
    }
}

/// Runs a client subcommand's `future` to its end.
fn block_on(future: impl std::future::Future<Output = anyhow::Result<()>>) -> anyhow::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(future)
}

// Shared with asapdb-server's test, which renders the CLI reference;
// no crate may depend on a binary crate.
#[cfg(test)]
#[path = "../../asapdb-server/src/cli_docs.rs"]
mod cli_docs;

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use asap_data_plane_server::engine::PrecomputeMode;
    use clap::error::ErrorKind;

    use super::*;

    /// docs/cli-reference/index.md's option tables for `asapdb-cli` and its
    /// subcommands are the ones clap's definition renders
    /// (`UPDATE_CLI_REFERENCE=1` rewrites them).
    #[test]
    fn cli_reference_matches_clap() {
        use clap::CommandFactory;
        if let Err(problem) = crate::cli_docs::check_or_update(&Cli::command()) {
            panic!("{problem}");
        }
    }

    fn parse(args: &[&str]) -> Result<Command, clap::Error> {
        Cli::try_parse_from(std::iter::once("asapdb-cli").chain(args.iter().copied()))
            .map(|cli| cli.command)
    }

    fn path(text: &str) -> Option<PathBuf> {
        Some(PathBuf::from(text))
    }

    /// `plan` takes today's planning flags; `--workload` needs `--out`,
    /// and `--plan` only writes collector views.
    #[test]
    fn plan_parses_the_planning_flags() {
        let Command::Plan(args) = parse(&[
            "plan",
            "--workload",
            "w.json",
            "--out",
            "plan.json",
            "--report",
            "report.json",
            "--ignore-accuracy-guarantees",
        ])
        .unwrap() else {
            panic!("not plan")
        };
        assert_eq!(args.workload, path("w.json"));
        assert_eq!(args.out, path("plan.json"));
        assert_eq!(args.report, path("report.json"));
        assert!(args.ignore_accuracy_guarantees);

        let Command::Plan(args) = parse(&[
            "plan",
            "--plan",
            "plan.json",
            "--collector-capabilities",
            "caps.json",
            "--emit-collector-views",
            "cv.json",
            "--otlp-promote-resource-attributes",
            "a,b",
        ])
        .unwrap() else {
            panic!("not plan")
        };
        assert_eq!(args.plan, path("plan.json"));
        assert_eq!(args.otlp_promote_resource_attributes, ["a", "b"]);

        let kind = |args: &[&str]| parse(args).unwrap_err().kind();
        assert_eq!(
            kind(&["plan", "--workload", "w.json"]),
            ErrorKind::MissingRequiredArgument
        );
        assert_eq!(
            kind(&["plan", "--plan", "p.json", "--out", "o.json"]),
            ErrorKind::ArgumentConflict
        );
        assert_eq!(kind(&["plan"]), ErrorKind::MissingRequiredArgument);
    }

    /// The old top-level form is gone: flags need a subcommand.
    #[test]
    fn flags_without_a_subcommand_are_refused() {
        assert!(parse(&["--workload", "w.json", "--out", "plan.json"]).is_err());
        assert!(parse(&[]).is_err());
    }

    /// `parallelism` keeps its flags.
    #[test]
    fn parallelism_parses_its_flags() {
        let Command::Parallelism(args) = parse(&[
            "parallelism",
            "--plan",
            "plan.json",
            "--cores",
            "8",
            "--build-as-samples-arrive",
            "false",
            "--format",
            "json",
        ])
        .unwrap() else {
            panic!("not parallelism")
        };
        assert_eq!(args.plan, path("plan.json"));
        assert_eq!(args.cores, Some(8));
        assert!(!args.build_as_samples_arrive);
        assert_eq!(args.format, parallelism::ViewFormat::Json);
        assert!(parse(&["parallelism"]).is_err());
    }

    /// `check` takes the server's flags, with the server's defaults and
    /// conflicts.
    #[test]
    fn check_parses_the_servers_flags() {
        let Command::Check(args) = parse(&[
            "check",
            "--plan",
            "plan.json",
            "--workload",
            "w.json",
            "--collector-views",
            "cv.json",
            "--no-forward",
            "--ingest-threads",
            "3",
            "--precompute-mode",
            "window",
        ])
        .unwrap() else {
            panic!("not check")
        };
        let install = args.server;
        assert_eq!(install.plan, PathBuf::from("plan.json"));
        assert_eq!(install.workload, path("w.json"));
        assert_eq!(install.collector_views, path("cv.json"));
        assert!(install.no_forward);
        assert_eq!(install.ingest_threads, 3);
        assert_eq!(install.precompute_mode, PrecomputeMode::Window);

        let Command::Check(args) = parse(&["check", "--plan", "plan.json"]).unwrap() else {
            panic!("not check")
        };
        // The server's default.
        assert_eq!(args.server.precompute_mode, PrecomputeMode::Push);
        assert_eq!(
            parse(&["check"]).unwrap_err().kind(),
            ErrorKind::MissingRequiredArgument
        );
        // The server's own flags that do not change the install, and its
        // conflicts.
        let Command::Check(args) = parse(&[
            "check",
            "--plan",
            "plan.json",
            "--listen",
            "0.0.0.0:9000",
            "--view-dir",
            "views",
            "--run-memory-limit-bytes",
            "0",
        ])
        .unwrap() else {
            panic!("not check")
        };
        assert_eq!(args.server.listen, "0.0.0.0:9000");
        assert_eq!(args.server.run_memory_limit_bytes, 0);
        assert_eq!(
            parse(&[
                "check",
                "--plan",
                "p",
                "--no-forward",
                "--raw-store-url",
                "http://vm"
            ])
            .unwrap_err()
            .kind(),
            ErrorKind::ArgumentConflict
        );
    }

    /// The client subcommands share `--server` (default the server's
    /// `--listen` port on this host).
    #[test]
    fn client_subcommands_parse_their_flags_and_the_shared_server_flag() {
        let Command::Query(args) = parse(&[
            "query",
            "sum(up)",
            "--start",
            "0",
            "--end",
            "60",
            "--step",
            "15s",
            "--format",
            "json",
            "--server",
            "http://127.0.0.1:9000",
        ])
        .unwrap() else {
            panic!("not query")
        };
        assert_eq!(args.query, "sum(up)");
        assert_eq!(args.start.as_deref(), Some("0"));
        assert_eq!(args.step.as_deref(), Some("15s"));
        assert_eq!(args.format, query::AnswerFormat::Json);
        assert_eq!(args.language, query::QueryLanguage::Promql);
        assert_eq!(
            args.connection.url("/api/v1/query"),
            "http://127.0.0.1:9000/api/v1/query"
        );
        let kind = |args: &[&str]| parse(args).unwrap_err().kind();
        assert_eq!(
            kind(&["query", "up", "--time", "1", "--start", "0"]),
            ErrorKind::ArgumentConflict
        );
        assert_eq!(
            kind(&["query", "up", "--start", "0"]),
            ErrorKind::MissingRequiredArgument
        );

        let Command::Import(args) = parse(&[
            "import",
            "--ingest-file",
            "rows.csv",
            "--ingest-metric-name",
            "data",
            "--ingest-value-col",
            "v",
            "--ingest-label-cols",
            "job,instance",
            "--ingest-timestamp-col",
            "ts",
            "--ingest-file-advance-watermark",
        ])
        .unwrap() else {
            panic!("not import")
        };
        assert_eq!(args.file.ingest_file, path("rows.csv"));
        assert_eq!(args.file.ingest_label_cols, ["job", "instance"]);
        assert!(args.file.ingest_file_advance_watermark);
        assert_eq!(args.connection.server, "http://localhost:8088");
        assert_eq!(
            kind(&["import", "--ingest-file", "rows.csv"]),
            ErrorKind::MissingRequiredArgument
        );
        // `--ingest-file` is required here (the server's is optional).
        assert_eq!(
            kind(&[
                "import",
                "--ingest-metric-name",
                "data",
                "--ingest-value-col",
                "v"
            ]),
            ErrorKind::MissingRequiredArgument
        );
        assert_eq!(args.connection.timeout, 30);

        let Command::Status(args) = parse(&["status"]).unwrap() else {
            panic!("not status")
        };
        assert_eq!(args.connection.server, "http://localhost:8088");
    }
}
