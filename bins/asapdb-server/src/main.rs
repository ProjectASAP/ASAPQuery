use std::time::Duration;

use clap::Parser;

/// jemalloc: Remote Write decoding and query runs allocate many small,
/// short-lived objects across threads.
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
use asap_data_plane_server::router;
use asap_data_plane_server::server_args::ServerArgs;
use asap_data_plane_server::startup::{serve, Startup};

/// Serve Remote Write ingestion and the Prometheus query API for a plan.
#[derive(Parser)]
#[command(name = "asapdb-server")]
struct Cli {
    #[command(flatten)]
    args: ServerArgs,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Cli::parse().args;
    let Startup {
        data_plane: state,
        file_source,
        advance_watermark,
    } = serve(&args)?;
    tracing::info!(queries = state.queries.len(), "installed plan");
    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    tracing::info!(address = %listener.local_addr()?, "listening");
    let app = router(&state);
    // Set once the engine is drained: the servers then finish the requests
    // in flight, with the query workers still running, and stop.
    let (stop_serving, serving_stopped) = tokio::sync::watch::channel(false);
    let stopped = |mut receiver: tokio::sync::watch::Receiver<bool>| async move {
        let _ = receiver.wait_for(|&stop| stop).await;
    };
    let http = axum::serve(listener, app).with_graceful_shutdown(stopped(serving_stopped.clone()));
    let http = async move { anyhow::Ok(http.await?) };
    let grpc_listener = match &args.otlp_grpc_listen {
        Some(address) => {
            let listener = tokio::net::TcpListener::bind(address).await?;
            tracing::info!(address = %listener.local_addr()?, "OTLP over gRPC listening");
            Some(listener)
        }
        None => None,
    };
    // The servers and the file task hold handles, not the data plane, which
    // the shutdown below takes to stop its thread groups and wait for them.
    let grpc = {
        let (ingest, limits, labels) = (
            state.engine.ingest().clone(),
            state.otlp_limits(),
            state.otlp_label_options.clone(),
        );
        let stop = stopped(serving_stopped.clone());
        async move {
            match grpc_listener {
                Some(listener) => {
                    asap_ingest_otlp::serve_grpc(ingest, limits, labels, listener, stop)
                        .await
                        .map_err(|error| anyhow::anyhow!(error))
                }
                None => Ok(()),
            }
        }
    };
    let (stop_file, file_stopped) = tokio::sync::watch::channel(false);
    let file_ingest = state.engine.ingest().clone();
    let file = async move {
        let Some(source) = file_source else {
            return anyhow::Ok(());
        };
        let path = source.path.clone();
        // A shutdown refuses the file's next rows: stop reading it, not
        // fail.
        tokio::select! {
            biased;
            () = stopped(file_stopped) => {
                tracing::info!(path = %path.display(), "shutdown: file ingest stopped");
            }
            read = asap_ingest_file::ingest_file(file_ingest, source, advance_watermark) => {
                tracing::info!(path = %path.display(), rows = read?.rows, "file ingested");
            }
        }
        Ok(())
    };
    let serving = async { tokio::try_join!(http, grpc, file).map(|_| ()) };
    tokio::pin!(serving);
    tokio::select! {
        // The servers end only on an error before a shutdown; the windows
        // already refreshed are still written before the process exits.
        served = &mut serving => {
            let timeout = Duration::from_secs(args.shutdown_timeout_seconds);
            tokio::task::spawn_blocking(move || state.stop_and_wait(timeout)).await?;
            return served;
        }
        signal = shutdown_signal() => signal?,
    }

    // One deadline for the whole shutdown, so neither a slow disk nor a
    // request that does not finish holds the process.
    let timeout = Duration::from_secs(args.shutdown_timeout_seconds);
    let deadline = tokio::time::Instant::now() + timeout;
    let _ = stop_file.send(true);
    state.stop();
    let engine = state.engine.clone();
    tracing::info!(
        persist_backlog_windows = engine.persist_backlog_windows(),
        "shutdown: writes refused (503); waiting for the refreshed windows to be written"
    );
    let mut drained = tokio::task::spawn_blocking(move || {
        let all_written = state.wait_for_engine(timeout);
        (state, all_written)
    });
    // The servers keep answering queries while the engine drains.
    let (state, all_written) = tokio::select! {
        drained = &mut drained => drained?,
        served = &mut serving => {
            served?;
            drained.await?
        }
    };
    if all_written {
        tracing::info!("shutdown: every refreshed window is written and synced");
    } else {
        tracing::error!(
            persist_backlog_windows = engine.persist_backlog_windows(),
            timeout_seconds = args.shutdown_timeout_seconds,
            "shutdown: the refreshed windows were not all written and synced; the ones left are lost"
        );
    }
    let _ = stop_serving.send(true);
    match tokio::time::timeout_at(deadline, &mut serving).await {
        Ok(served) => {
            served?;
            tracing::info!("shutdown: servers stopped");
        }
        Err(_) => tracing::warn!(
            timeout_seconds = args.shutdown_timeout_seconds,
            "shutdown: requests still in flight at the deadline are dropped"
        ),
    }
    // The query workers and the forwarder stop only once no request needs
    // them.
    let time_left = deadline.saturating_duration_since(tokio::time::Instant::now());
    let threads_stopped =
        tokio::task::spawn_blocking(move || state.stop_and_wait(time_left)).await?;
    if !threads_stopped {
        tracing::warn!(
            timeout_seconds = args.shutdown_timeout_seconds,
            "shutdown: the query workers or the raw forwarder did not stop by the deadline"
        );
    }
    anyhow::ensure!(all_written, "refreshed windows were lost at shutdown");
    Ok(())
}

/// Waits for SIGTERM or SIGINT.
async fn shutdown_signal() -> anyhow::Result<()> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let name = tokio::select! {
        _ = terminate.recv() => "SIGTERM",
        _ = interrupt.recv() => "SIGINT",
    };
    tracing::info!(signal = name, "shutdown: signal received");
    Ok(())
}

#[cfg(test)]
mod cli_docs;

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::Cli;

    /// docs/cli-reference/index.md's option tables for `asapdb-server` are the ones
    /// clap's definition renders (`UPDATE_CLI_REFERENCE=1` rewrites them).
    #[test]
    fn cli_reference_matches_clap() {
        if let Err(problem) = crate::cli_docs::check_or_update(&Cli::command()) {
            panic!("{problem}");
        }
    }
}
