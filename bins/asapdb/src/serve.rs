//! `asapdb serve`: runs a server until SIGTERM or SIGINT.

use std::future::IntoFuture;
use std::os::fd::AsFd;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use asap_data_plane_server::settings::{ExistingDatabase, Settings};
use asap_data_plane_server::startup::{PlanSource, ServerBuild};
use asap_data_plane_server::{router, starting_router, DataPlane, StartPhase};
use asap_ingest_file::FileSource;
use clap::ArgGroup;
use tokio::net::TcpListener;
use tokio::signal::unix::{signal, Signal, SignalKind};
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

use crate::server_args::ServerArgs;
use crate::VERSION;

/// Run a server. It takes in samples from the data sources, computes the views
/// of its plan, and answers queries from them. Given a workload, the server
/// opens its port, plans the workload, and saves the plan in its data
/// directory. A restart uses the saved plan again if the workload, the planning
/// settings, `query.result_cache` and the AsapDB version are the same.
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
    // An empty `RUST_LOG` is as good as none.
    let from_environment = std::env::var(EnvFilter::DEFAULT_ENV)
        .ok()
        .filter(|filter| !filter.trim().is_empty())
        .map(EnvFilter::try_new)
        .transpose();
    let (filter, invalid) = match from_environment {
        Ok(filter) => (filter, None),
        Err(error) => (None, Some(error)),
    };
    tracing_subscriber::fmt()
        .with_env_filter(filter.unwrap_or_else(|| level.into()))
        .init();
    if let Some(error) = invalid {
        tracing::warn!(%error, "RUST_LOG is not valid; the setting log.level ({level}) is used");
    }
    let inputs = args.server.check(settings)?;
    let settings = &inputs.settings;
    let file_source = settings
        .file()
        .map(|file| file.adapter_source())
        .transpose()?;
    // The file is read once serving starts; a file the read would stop on
    // at its start (missing, a column not in its header, a first row that
    // does not parse) stops the start instead.
    if let Some(source) = &file_source {
        asap_ingest_file::check_first_row(source)?;
    }
    // Held until the process ends.
    let data_directory = inputs.open_data_directory()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let context = runtime.enter();
    // Planning and the install run on this thread and cannot be
    // interrupted: a signal meanwhile ends the process.
    let exit_on_signal = runtime.spawn(exit_on_signal(ShutdownSignals::new()?));
    let listeners = runtime.block_on(Listeners::bind(settings))?;
    let refusing = RefusingServer::start(&listeners)?;
    if let Some(database) = &settings.existing_database {
        runtime.spawn(warn_unless_it_answers(database.clone()));
    }
    let plan = match &inputs.plan_source {
        Some(PlanSource::Workload(workload)) => {
            let directory = data_directory.as_ref().expect("opened to save the plan in");
            workload.saved_or_new_plan(directory, server_build(), || {
                tracing::info!("planning the workload");
                refusing.enter(StartPhase::Planning);
            })?
        }
        Some(PlanSource::Plan(plan)) => plan.clone(),
        None => unreachable!("clap requires --workload or --plan"),
    };
    refusing.enter(StartPhase::Loading);
    let state = Arc::new(inputs.install(&plan, data_directory.as_ref())?);
    tracing::info!(
        plan_id = state.engine.plan_id(),
        queries = state.queries.len(),
        "installed plan"
    );
    let shutdown = ShutdownSignals::new()?;
    exit_on_signal.abort();
    let served = runtime.block_on(async {
        refusing.stop().await;
        serve(settings, listeners, file_source, state, shutdown).await
    });
    drop(context);
    // Does not wait for a request that outlived the shutdown.
    runtime.shutdown_background();
    served
}

/// The bound ports: HTTP, and OTLP over gRPC when it is configured.
struct Listeners {
    http: TcpListener,
    grpc: Option<TcpListener>,
}

impl Listeners {
    /// Before planning, which can take minutes, and before the stored views
    /// are read: an address in use fails the start at once.
    async fn bind(settings: &Settings) -> anyhow::Result<Self> {
        let http = listen(&settings.listen.http).await?;
        tracing::info!(address = %http.local_addr()?, "listening");
        let grpc = match settings.otlp().and_then(|otlp| otlp.grpc_listen.as_ref()) {
            Some(address) => {
                let grpc = listen(address).await?;
                tracing::info!(address = %grpc.local_addr()?, "OTLP over gRPC listening");
                Some(grpc)
            }
            None => None,
        };
        Ok(Self { http, grpc })
    }
}

/// Serves `state` on `listeners` until a shutdown signal, and reads
/// `file_source` into it.
async fn serve(
    settings: &Settings,
    listeners: Listeners,
    file_source: Option<FileSource>,
    state: Arc<DataPlane>,
    mut shutdown: ShutdownSignals,
) -> anyhow::Result<()> {
    let app = router(state.clone());
    // Set once the engine is drained: the servers then finish the requests
    // in flight and stop.
    let (stop_serving, serving_stopped) = watch::channel(false);
    let stopped = |mut receiver: watch::Receiver<bool>| async move {
        let _ = receiver.wait_for(|&stop| stop).await;
    };
    let http =
        axum::serve(listeners.http, app).with_graceful_shutdown(stopped(serving_stopped.clone()));
    let http = async move { anyhow::Ok(http.await?) };
    let grpc = async {
        match listeners.grpc {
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
    let close_windows_at_end_of_file = settings
        .file()
        .is_some_and(|file| file.close_windows_at_end_of_file);
    let (stop_file, file_stopped) = watch::channel(false);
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
            read = asap_ingest_file::ingest_file(state.engine.ingest().clone(), source, close_windows_at_end_of_file) => {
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
        "shutdown: writes refused (503); waiting for the last windows and accepted writes"
    );
    let engine = state.clone();
    let drained = async {
        let windows = tokio::task::spawn_blocking(move || engine.engine.wait_stopped(timeout));
        let writes = async {
            match &state.raw_forward {
                Some(forwarder) => forwarder.wait_delivered(deadline).await,
                None => Ok(()),
            }
        };
        let (all_written, delivered) = tokio::join!(windows, writes);
        anyhow::Ok((all_written?, delivered))
    };
    tokio::pin!(drained);
    // The servers keep answering queries while the engine drains.
    let (all_written, delivered) = tokio::select! {
        drained = &mut drained => drained?,
        served = &mut serving => {
            served?;
            drained.await?
        }
    };
    if all_written {
        tracing::info!("shutdown: every computed window is on disk");
    } else {
        tracing::error!(
            persist_backlog_windows = state.engine.persist_backlog_windows(),
            timeout_seconds = settings.shutdown_timeout_seconds,
            "shutdown: not every computed window reached the disk in time; the ones left are lost"
        );
    }
    if let Err(lost) = delivered {
        tracing::error!(
            lost_requests = lost.requests,
            lost_bytes = lost.bytes,
            timeout_seconds = settings.shutdown_timeout_seconds,
            "shutdown: the existing database did not take every accepted write in time; the ones left are lost"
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
    anyhow::ensure!(all_written, "windows were lost at shutdown");
    anyhow::ensure!(
        delivered.is_ok(),
        "writes to the existing database were lost at shutdown"
    );
    Ok(())
}

/// The server that answers on the ports until the data plane is installed:
/// `asapdb status` gets the phase, and every other request is refused so
/// that its sender retries ([`starting_router`],
/// [`asap_ingest_otlp::refuse_grpc`]).
struct RefusingServer {
    /// What the start is doing; dropping it stops the server.
    phase: watch::Sender<StartPhase>,
    server: tokio::task::JoinHandle<()>,
}

impl RefusingServer {
    /// Serves on a second handle of each socket: the ports stay open between
    /// this server and the one after it.
    fn start(listeners: &Listeners) -> anyhow::Result<Self> {
        let (phase, receiver) = watch::channel(StartPhase::Loading);
        let stopped = |mut phase: watch::Receiver<StartPhase>| async move {
            while phase.changed().await.is_ok() {}
        };
        let http = axum::serve(
            second_handle(&listeners.http)?,
            starting_router(receiver.clone()),
        )
        .with_graceful_shutdown(stopped(receiver.clone()));
        let grpc = listeners.grpc.as_ref().map(second_handle).transpose()?;
        let server = tokio::spawn(async move {
            let grpc = async {
                if let Some(listener) = grpc {
                    let phase = receiver.clone();
                    let message = move || phase.borrow().refusal();
                    let _ =
                        asap_ingest_otlp::refuse_grpc(message, listener, stopped(receiver)).await;
                }
            };
            let _ = tokio::join!(http.into_future(), grpc);
        });
        Ok(Self { phase, server })
    }

    /// Reports `phase` from now on.
    fn enter(&self, phase: StartPhase) {
        self.phase.send_replace(phase);
    }

    /// Waits up to 1 s for the requests in flight; a slower one still gets
    /// its 503.
    async fn stop(mut self) {
        drop(self.phase);
        if tokio::time::timeout(Duration::from_secs(1), &mut self.server)
            .await
            .is_err()
        {
            self.server.abort();
        }
    }
}

/// This executable, as `build.rs` describes it.
fn server_build() -> ServerBuild {
    ServerBuild {
        version: VERSION,
        built_from_commit: env!("ASAPDB_BUILT_FROM_COMMIT") == "true",
    }
}

/// A second handle of `listener`'s socket.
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

/// Warns when `database` gives no HTTP answer. The server runs anyway: it
/// answers the planned queries, and the database may come back.
async fn warn_unless_it_answers(database: ExistingDatabase) {
    let request = reqwest::Client::new()
        .get(&database.url)
        .timeout(Duration::from_secs(5));
    if let Err(error) = request.send().await {
        tracing::warn!(
            url = database.url_without_credentials(),
            %error,
            "the existing database does not answer; the requests sent to it fail until it does"
        );
    }
}

/// Ends the process on a shutdown signal: before the data plane is
/// installed there is nothing to drain.
async fn exit_on_signal(mut shutdown: ShutdownSignals) {
    shutdown.received().await;
    std::process::exit(0);
}

/// SIGTERM and SIGINT.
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
