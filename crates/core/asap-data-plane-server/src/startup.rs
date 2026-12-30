//! The server's startup up to binding its ports: the flags checked (the
//! listen addresses parsed, the `--ingest-file` options, and the file's
//! header and first row read), the plan and the files installed with it read
//! and checked, the view directory checked, and the storage, both engines
//! and the adapters' state built with the plan installed. `asapdb-server`
//! runs it with [`serve`], then binds and serves; `asapdb-cli check` runs
//! the same steps with [`check`], without writing the view directory,
//! starting the raw-store forwarder, binding a port or contacting a remote
//! store, so it refuses a command line exactly when the server's start
//! would, with the same message.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use asap_executor::planner::plan::installable_plan::InstallablePlan;
use asap_executor::planner::workload::PlanningWorkload;
use asap_ingest_engine::{CollectorViewOptions, IngestionOptions, RawMetrics, TableLayouts};

use crate::collector_views_file;
use crate::engine::EngineOptions;
use crate::server_args::ServerArgs;
use crate::DataPlane;

/// What [`startup`] is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartupMode {
    /// `asapdb-server`: views persisted in `--view-dir` (the start noted
    /// there, the collector-views file saved), the raw-store forwarder
    /// started.
    Serve,
    /// `asapdb-cli check`: the view directory is checked and its saved
    /// collector-views files read, never written; the views are kept in
    /// memory and the raw-store forwarder is not started.
    Check,
}

/// What [`serve`] built, ready to serve.
pub struct Startup {
    /// The installed data plane.
    pub state: Arc<DataPlane>,
    /// The file `--ingest-file` names, read once serving starts.
    pub file_source: Option<asap_ingest_file::FileSource>,
    /// `--ingest-file-advance-watermark`.
    pub advance_watermark: bool,
}

/// The server's start for `args` up to binding its ports: `asapdb-server` binds and serves what it
/// returns. An error is the one the server stops with.
pub fn serve(args: &ServerArgs) -> anyhow::Result<Startup> {
    startup(args, StartupMode::Serve)
}

/// Runs the server's start for `args` up to binding its ports, in `mode`.
fn startup(args: &ServerArgs, mode: StartupMode) -> anyhow::Result<Startup> {
    let args = args.clone();
    for (flag, address) in [
        ("--listen", Some(&args.listen)),
        ("--otlp-grpc-listen", args.otlp_grpc_listen.as_ref()),
    ] {
        if let Some(address) = address {
            listen_address(flag, address)?;
        }
    }
    let advance_watermark = args.ingest_file.ingest_file_advance_watermark;
    let file_source = args.ingest_file.clone().source()?;
    // The file is read once serving starts; a file the read would stop on
    // at its start (missing, a column not in its header, a first row that
    // does not parse) stops the start instead.
    if let Some(source) = &file_source {
        asap_ingest_file::check_first_row(source)?;
    }
    let plan = std::fs::read_to_string(&args.plan)?;
    let data_workload = match &args.workload {
        Some(path) => {
            let workload: PlanningWorkload = serde_json::from_str(&std::fs::read_to_string(path)?)
                .with_context(|| format!("parsing {}", path.display()))?;
            let installable = InstallablePlan::from_json(&plan)?;
            Some(
                asap_ingest_engine::data_workload_of_plan(&installable, workload)
                    .with_context(|| format!("--workload {}", path.display()))?,
            )
        }
        None => None,
    };
    let (collector, raw_metrics, views_file) = match &args.collector_views {
        Some(path) => {
            let file = collector_views_file::read(path)?;
            (
                CollectorViewOptions::from(&file),
                RawMetrics::of_views_file(&file),
                Some(file),
            )
        }
        None => (
            CollectorViewOptions::default(),
            RawMetrics::AllScanned,
            None,
        ),
    };
    let table_layouts = match &args.table_layouts {
        Some(path) => {
            let parse = |text: String| TableLayouts::from_json(&text);
            std::fs::read_to_string(path)
                .map_err(anyhow::Error::from)
                .and_then(parse)
                .with_context(|| format!("--table-layouts {}", path.display()))?
        }
        None => TableLayouts::default(),
    };
    let table_layouts = Arc::new(table_layouts);
    // Without a collector-views file the flag's names are promoted (a
    // raw-only deployment follows Prometheus' `promote_resource_attributes`).
    let mut otlp_label_options =
        asap_ingest_otlp::LabelOptions::from_flag(&args.otlp_promote_resource_attributes);
    if let Some(file) = &views_file {
        otlp_label_options = collector_views_file::otlp_label_options(otlp_label_options, file)
            .map_err(anyhow::Error::msg)?;
    }
    let forward_timeout = Duration::from_secs(args.forward_timeout_seconds);
    let view_dir = (!args.no_view_persistence).then(|| args.view_dir.clone());
    if let Some(dir) = &view_dir {
        check_view_dir(dir)?;
    }
    let views_file_dir = view_dir.clone();
    let options = |previous_plan_match_keys, view_dir| EngineOptions {
        ingestion: IngestionOptions {
            allowed_lateness_ms: args.allowed_lateness_ms,
            max_future_ms: args.max_future_ms,
            stream_start_ms: args.stream_start_ms,
            view_retention_margin_ms: args.view_retention_margin_ms,
            raw_metrics: raw_metrics.clone(),
        },
        max_queued_samples: args.max_queued_samples,
        max_precompute_backlog: args.max_precompute_backlog,
        ingest_threads: args.ingest_threads,
        precompute_threads: args.precompute_threads,
        persist_threads: args.persist_threads,
        persist_delay_ms: test_persist_delay_ms(),
        max_persist_backlog_bytes: args.max_persist_backlog_bytes,
        no_forward: args.no_forward,
        run_memory_limit_bytes: args.run_memory_limit_bytes,
        query_threads: args.query_threads,
        share_one_evaluation_results: !args.no_shared_results,
        label_pushdown: !args.no_label_pushdown,
        table_layouts: table_layouts.clone(),
        query_time_results_retention_ms: args.query_time_results_retention_ms,
        query_time_results_max_bytes: args.query_time_results_max_bytes,
        result_cache: !args.no_result_cache,
        result_cache_max_bytes: args.result_cache_bytes,
        view_dir,
        view_sync_interval_ms: args.view_sync_interval_ms,
        view_cache_max_bytes: args.view_cache_max_bytes,
        view_cache_idle_ms: args.view_cache_idle_ms,
        view_segment_ms: args.view_segment_ms,
        view_read: args.view_read.into(),
        precompute_mode: args.precompute_mode,
        precompute_memory_budget_bytes: args.precompute_memory_budget_bytes,
        push_batching: asap_ingest_engine::MorselBatching {
            max_samples: args.push_batch_samples,
            max_age_ms: args.push_batch_max_ms,
        },
        collector: CollectorViewOptions {
            previous_plan_match_keys,
            ..collector.clone()
        },
        data_workload: data_workload.clone(),
        ..EngineOptions::default()
    };
    let start = |previous_plan_match_keys, view_dir| {
        DataPlane::with_options(
            plan.clone(),
            args.prometheus_url.clone(),
            options(previous_plan_match_keys, view_dir),
        )
    };
    let state = match (mode, &views_file, &views_file_dir) {
        // The saved views file changes only after the plan is installed.
        (StartupMode::Serve, Some(file), Some(dir)) => {
            collector_views_file::start_then_save(dir, file, |keys| start(keys, view_dir.clone()))?
        }
        (StartupMode::Serve, _, _) => start(Vec::new(), view_dir.clone())?,
        (StartupMode::Check, Some(file), Some(dir)) => {
            let previous = collector_views_file::previous_plan_match_keys(dir, file)?;
            start(previous.keys, None)?
        }
        (StartupMode::Check, _, _) => start(Vec::new(), None)?,
    };
    let mut state = state
        .with_forward_timeout(forward_timeout)
        .with_otlp_label_options(otlp_label_options);
    if let Some(url) = &args.clickhouse_url {
        let fallback = asap_query_clickhouse_http::ClickHouseHttpFallback::new(
            url,
            &args.clickhouse_database,
            forward_timeout,
        );
        state = state.with_clickhouse_fallback(fallback)?;
    }
    if let (StartupMode::Serve, Some(url)) = (mode, &args.raw_store_url) {
        let mut options = asap_ingest_engine::RawForwardOptions::new(url.clone());
        options.max_queued_bytes = args.raw_forward_queue_bytes;
        options.concurrency = args.raw_forward_concurrency;
        state = state.with_raw_forward(options)?;
        tracing::info!(raw_store = %url, "forward mode: raw samples and unplanned queries go to the raw store");
    }
    Ok(Startup {
        state: Arc::new(state),
        file_source,
        advance_watermark,
    })
}

/// A command line [`check`] found the server starts with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckedStartup {
    /// The installed plan's id.
    pub plan_id: String,
    /// The plan's queries, in root order.
    pub queries: Vec<String>,
}

/// Runs the server's start for `args` without serving
/// (the view directory only read, the views in memory, no raw-store
/// forwarder), then stops the engine. An error is the one the
/// server would stop with. It does not bind `--listen` or
/// `--otlp-grpc-listen`, contact Prometheus, ClickHouse or the raw store,
/// write the view directory, or read `--ingest-file` past its header and
/// first row.
pub fn check(args: &ServerArgs) -> anyhow::Result<CheckedStartup> {
    let started = startup(args, StartupMode::Check)?;
    let engine = &started.state.engine;
    let checked = CheckedStartup {
        plan_id: engine.plan_id().to_string(),
        queries: started.state.queries.clone(),
    };
    engine.stop();
    engine.wait_stopped(Duration::from_secs(10));
    Ok(checked)
}

/// Checks that `address` (of `flag`) is an address the server can bind to:
/// a socket address, or a host name and port that resolve to one. Nothing is
/// bound.
fn listen_address(flag: &str, address: &str) -> anyhow::Result<()> {
    use std::net::ToSocketAddrs;
    let mut resolved = address
        .to_socket_addrs()
        .with_context(|| format!("{flag} {address}: not an address to listen on"))?;
    anyhow::ensure!(
        resolved.next().is_some(),
        "{flag} {address}: resolves to no address"
    );
    Ok(())
}

/// Checks `--view-dir` without writing it: an existing one must be a
/// directory the server can read and write; a missing one is created at
/// start, so its nearest existing ancestor must be a directory it can
/// write.
fn check_view_dir(dir: &Path) -> anyhow::Result<()> {
    let shown = dir.display();
    match std::fs::metadata(dir) {
        Ok(metadata) if metadata.is_dir() => {
            std::fs::read_dir(dir).with_context(|| format!("--view-dir {shown}: reading it"))?;
            writable(dir).with_context(|| format!("--view-dir {shown}: writing to it"))
        }
        Ok(_) => anyhow::bail!("--view-dir {shown} is not a directory"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let ancestor = dir
                .ancestors()
                .skip(1)
                .find(|ancestor| ancestor.as_os_str().is_empty() || ancestor.exists())
                .filter(|ancestor| !ancestor.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            if !ancestor.is_dir() {
                anyhow::bail!(
                    "--view-dir {shown}: {} is not a directory",
                    ancestor.display()
                );
            }
            writable(ancestor).with_context(|| {
                format!("--view-dir {shown}: creating it in {}", ancestor.display())
            })
        }
        Err(error) => Err(error).with_context(|| format!("--view-dir {shown}")),
    }
}

/// `Ok` when this process may create entries in directory `dir`
/// (`access(2)` with `W_OK | X_OK`), without creating any.
fn writable(dir: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes())?;
    // SAFETY: `path` is a valid NUL-terminated string for the call.
    if unsafe { libc::access(path.as_ptr(), libc::W_OK | libc::X_OK) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

/// For tests: how long each persist thread waits before writing each
/// window, as a slow disk would (`ASAP_TEST_PERSIST_DELAY_MS`).
#[cfg(feature = "test-support")]
fn test_persist_delay_ms() -> u64 {
    std::env::var("ASAP_TEST_PERSIST_DELAY_MS")
        .ok()
        .and_then(|ms| ms.parse().ok())
        .unwrap_or(0)
}

#[cfg(not(feature = "test-support"))]
fn test_persist_delay_ms() -> u64 {
    0
}
