//! `asapdb serve`: runs a server until SIGTERM or SIGINT.

use std::future::IntoFuture;
use std::os::fd::AsFd;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use asap_data_plane_server::settings::QueryFallback;
use asap_data_plane_server::startup::{ServerBuild, ServerInputs, WorkloadToPlan};
use asap_data_plane_server::{planning_router, router, PLANNING_MESSAGE};
use clap::ArgGroup;
use tokio::net::TcpListener;
use tokio::signal::unix::{signal, Signal, SignalKind};
use tracing_subscriber::EnvFilter;

use crate::server_args::ServerArgs;
use crate::VERSION;

/// Run a server: it ingests samples from the data sources, keeps the plan's
/// views, and answers queries. Given a workload, it opens its port, plans
/// the workload, and keeps the plan in the data directory, so that a
/// restart with the same workload and planning settings does not plan again.
#[derive(clap::Args, Debug)]
#[command(group(ArgGroup::new("served").args(["workload", "plan"]).required(true)))]
pub struct ServeArgs {
    #[command(flatten)]
    server: ServerArgs,
}

/// `asapdb serve`: starts the server and serves until SIGTERM or SIGINT.
pub fn run(args: &ServeArgs) -> anyhow::Result<()> {
    let settings = args.server.settings()?;
    let level = settings.log.level.as_str();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| level.into()))
        .init();
    let inputs = args.server.check(settings)?;
    let runtime = tokio::runtime::Runtime::new()?;
    let served = runtime.block_on(serve(inputs));
    // Planning cannot be interrupted: a shutdown leaves it behind.
    runtime.shutdown_background();
    served
}

async fn serve(inputs: ServerInputs) -> anyhow::Result<()> {
    let mut shutdown = ShutdownSignals::new()?;
    let settings = &inputs.settings;
    let file = settings.file();
    let file_source = file.map(|file| file.source()).transpose()?;
    // The file is read once serving starts; a file the read would stop on
    // at its start (missing, a column not in its header, a first row that
    // does not parse) stops the start instead.
    if let Some(source) = &file_source {
        asap_ingest_file::check_first_row(source)?;
    }
    // The ports open before planning, which can take minutes, and before
    // the stored views are read: an address in use fails the start at once.
    let listener = listen(&settings.listen.http).await?;
    tracing::info!(address = %listener.local_addr()?, "listening");
    let mut grpc_listener = None;
    if let Some(address) = settings.otlp().and_then(|otlp| otlp.grpc_listen.as_ref()) {
        let bound = listen(address).await?;
        tracing::info!(address = %bound.local_addr()?, "OTLP over gRPC listening");
        grpc_listener = Some(bound);
    }
    if let Some(fallback) = &settings.query_fallback {
        tokio::spawn(warn_unless_it_answers(fallback.clone()));
    }
    // A plan given or saved needs no planning.
    let saved = match &inputs.workload {
        Some(workload) => workload.saved_plan(server_build())?,
        None => inputs.plan.clone(),
    };
    let plan = match (saved, &inputs.workload) {
        (Some(plan), _) => plan,
        (None, None) => anyhow::bail!("neither a workload nor a plan"),
        (None, Some(workload)) => {
            let while_planning = (
                second_handle(&listener)?,
                grpc_listener.as_ref().map(second_handle).transpose()?,
            );
            match make_plan(workload.clone(), while_planning, &mut shutdown).await? {
                Some(plan) => plan,
                None => return Ok(()),
            }
        }
    };
    let state = Arc::new(inputs.install(&plan)?);
    tracing::info!(
        plan_id = state.engine.plan_id(),
        queries = state.queries.len(),
        "installed plan"
    );
    let app = router(state.clone());
    // Set once the engine is drained: the servers then finish the requests
    // in flight and stop.
    let (stop_serving, serving_stopped) = tokio::sync::watch::channel(false);
    let stopped = |mut receiver: tokio::sync::watch::Receiver<bool>| async move {
        let _ = receiver.wait_for(|&stop| stop).await;
    };
    let http = axum::serve(listener, app).with_graceful_shutdown(stopped(serving_stopped.clone()));
    let http = async move { anyhow::Ok(http.await?) };
    let grpc = async {
        match grpc_listener {
            Some(listener) => asap_ingest_otlp::serve_grpc(
                state.engine.ingest().clone(),
                state.otlp_limits(),
                state.otlp_label_options.clone(),
                listener,
                stopped(serving_stopped.clone()),
            )
            .await
            .map_err(|error| anyhow::anyhow!(error)),
            None => Ok(()),
        }
    };
    let advance_watermark = file.is_some_and(|file| file.advance_watermark);
    let (stop_file, file_stopped) = tokio::sync::watch::channel(false);
    let file = async {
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
            read = asap_ingest_file::ingest_file(state.engine.ingest().clone(), source, advance_watermark) => {
                tracing::info!(path = %path.display(), rows = read?.rows, "file ingested");
            }
        }
        Ok(())
    };
    let serving = async { tokio::try_join!(http, grpc, file).map(|_| ()) };
    tokio::pin!(serving);
    tokio::select! {
        // The servers end only on an error before a shutdown.
        served = &mut serving => return served,
        () = shutdown.received() => {}
    }

    // One deadline for the whole shutdown, so neither a slow disk nor a
    // request that does not finish holds the process.
    let timeout = Duration::from_secs(settings.shutdown_timeout_seconds);
    let deadline = tokio::time::Instant::now() + timeout;
    let _ = stop_file.send(true);
    state.engine.stop();
    tracing::info!(
        persist_backlog_windows = state.engine.persist_backlog_windows(),
        "shutdown: writes refused (503); waiting for the refreshed windows to be written"
    );
    let engine = state.clone();
    let mut drained = tokio::task::spawn_blocking(move || engine.engine.wait_stopped(timeout));
    // The servers keep answering queries while the engine drains.
    let all_written = tokio::select! {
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
            persist_backlog_windows = state.engine.persist_backlog_windows(),
            timeout_seconds = settings.shutdown_timeout_seconds,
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
            timeout_seconds = settings.shutdown_timeout_seconds,
            "shutdown: requests still in flight at the deadline are dropped"
        ),
    }
    anyhow::ensure!(all_written, "refreshed windows were lost at shutdown");
    Ok(())
}

/// Plans the workload while answering on the HTTP and the OTLP gRPC
/// listener that the server is planning ([`planning_router`],
/// [`asap_ingest_otlp::refuse_grpc`]); returns the plan, or `None` when a
/// shutdown signal came first.
async fn make_plan(
    workload: WorkloadToPlan,
    (http, grpc): (TcpListener, Option<TcpListener>),
    shutdown: &mut ShutdownSignals,
) -> anyhow::Result<Option<String>> {
    tracing::info!("planning the workload");
    // Dropped once the plan is made, which ends every receiver's wait.
    let (stop, stopped) = tokio::sync::watch::channel(());
    let until_planned = |mut stopped: tokio::sync::watch::Receiver<()>| async move {
        let _ = stopped.changed().await;
    };
    let http =
        axum::serve(http, planning_router()).with_graceful_shutdown(until_planned(stopped.clone()));
    let mut server = tokio::spawn(async move {
        let grpc = async {
            if let Some(listener) = grpc {
                let served = asap_ingest_otlp::refuse_grpc(
                    PLANNING_MESSAGE,
                    listener,
                    until_planned(stopped),
                );
                let _ = served.await;
            }
        };
        let _ = tokio::join!(http.into_future(), grpc);
    });
    let planning = tokio::task::spawn_blocking(move || workload.make_plan(server_build()));
    let plan = tokio::select! {
        plan = planning => plan??,
        () = shutdown.received() => return Ok(None),
    };
    // Lets the requests in flight finish; one that does not is dropped.
    drop(stop);
    if tokio::time::timeout(Duration::from_secs(1), &mut server)
        .await
        .is_err()
    {
        server.abort();
    }
    Ok(Some(plan))
}

/// This executable, as `build.rs` describes it.
fn server_build() -> ServerBuild {
    ServerBuild {
        version: VERSION,
        uncommitted_changes: VERSION.contains("uncommitted changes"),
    }
}

/// A second handle of `listener`'s socket: the port stays open between the
/// server that answers while planning and the one after it.
fn second_handle(listener: &TcpListener) -> anyhow::Result<TcpListener> {
    let socket = listener.as_fd().try_clone_to_owned()?;
    Ok(TcpListener::from_std(socket.into())?)
}

/// A listener bound to `address`.
async fn listen(address: &str) -> anyhow::Result<TcpListener> {
    TcpListener::bind(address)
        .await
        .with_context(|| format!("listening on {address}"))
}

/// Warns when `fallback` gives no HTTP answer. The server runs anyway: it
/// answers the planned queries, and the database may come back.
async fn warn_unless_it_answers(fallback: QueryFallback) {
    let request = reqwest::Client::new()
        .get(fallback.url())
        .timeout(Duration::from_secs(5));
    if let Err(error) = request.send().await {
        tracing::warn!(
            url = fallback.url(),
            %error,
            "the query_fallback database does not answer; queries the plan does not answer fail until it does"
        );
    }
}

/// SIGTERM and SIGINT, from the server's start on.
struct ShutdownSignals {
    terminate: Signal,
    interrupt: Signal,
}

impl ShutdownSignals {
    fn new() -> anyhow::Result<Self> {
        Ok(Self {
            terminate: signal(SignalKind::terminate())?,
            interrupt: signal(SignalKind::interrupt())?,
        })
    }

    /// Waits for either signal.
    async fn received(&mut self) {
        let name = tokio::select! {
            _ = self.terminate.recv() => "SIGTERM",
            _ = self.interrupt.recv() => "SIGINT",
        };
        tracing::info!(signal = name, "shutdown: signal received");
    }
}
