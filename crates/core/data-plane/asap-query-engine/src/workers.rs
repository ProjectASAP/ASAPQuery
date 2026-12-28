//! The `query-N` workers: each runs one query to completion over the
//! newest published snapshot, so a query never waits for ingestion. A
//! run's output stream is not `Send`, so a run never moves between
//! threads. Their owner ([`QueryThreads`]) stops them; the
//! [`InstalledQueries`] handles only send them queries.

use std::sync::atomic::Ordering;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::AnswerSource;
use asap_executor::planner::plan::parallelism_plan::QueryParallelism;
use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;
use asap_installed_plan::PlanId;
use asap_self_instrumentation::Timer;
use asap_storage_engine::Snapshots;
use tokio::sync::oneshot;

use crate::Answer;
use crate::{CompiledQueries, QueryRunError, Snapshot};

type Reply<T> = oneshot::Sender<Result<T, QueryRunError>>;

/// A handle to the installed plan's compiled queries and the `query-N`
/// workers that run them. It sends the workers queries; only their owner,
/// [`QueryThreads`], stops them, and a handle does not keep them running:
/// once the owner has stopped them, a query is answered with an error.
#[derive(Clone)]
pub struct InstalledQueries {
    /// The plan the queries were compiled from.
    plan: PlanId,
    /// Queries for the worker threads.
    queries: Sender<WorkerMessage>,
    compiled: Arc<CompiledQueries>,
    /// The `query-N` workers running.
    workers: usize,
    /// The most steps of one range request in flight (data parallelism by
    /// time).
    range_steps_in_flight: usize,
    snapshots: Snapshots,
}

impl InstalledQueries {
    /// Starts `parallelism`'s workers running `compiled`, plan `plan`'s
    /// queries, over the snapshots `snapshots` reads. Returns a handle and
    /// the workers' owner.
    pub(crate) fn start(
        plan: PlanId,
        compiled: CompiledQueries,
        snapshots: Snapshots,
        parallelism: &QueryParallelism,
    ) -> std::io::Result<(Self, QueryThreads)> {
        let workers = (parallelism.workers as usize).max(1);
        let range_steps_in_flight = (parallelism.range_steps_in_flight as usize).max(1);
        let compiled = Arc::new(compiled);
        let (queries, jobs) = channel::<WorkerMessage>();
        let (exiting, exited) = channel::<()>();
        let threads = QueryThreads {
            worker_messages: queries.clone(),
            workers: spawn_query_workers(
                compiled.clone(),
                snapshots.clone(),
                jobs,
                exiting,
                workers,
            )?,
            exited: Mutex::new(exited),
        };
        let handle = Self {
            plan,
            queries,
            compiled,
            workers,
            range_steps_in_flight,
            snapshots,
        };
        Ok((handle, threads))
    }

    /// The root `source` names, if it was resolved against this plan.
    fn root(&self, source: &AnswerSource) -> Result<PhysicalASAPNodeId, QueryRunError> {
        match *source {
            AnswerSource::Planned { plan, root } if plan == self.plan => Ok(root),
            AnswerSource::Planned { .. } => Err(QueryRunError::PlanChanged),
        }
    }

    /// Answers `query`, resolved to `source`, at `time_ms`: from the result
    /// cache, or on a query worker from the newest snapshot published when
    /// the run starts ([`CompiledQueries::evaluate`]). Two queries at one
    /// evaluation time may read different snapshots. A query does not wait
    /// for writes acknowledged before it; an event-time barrier does
    /// (`advance_watermark` of the precompute engine).
    pub(crate) async fn instant(
        &self,
        source: &AnswerSource,
        query: &str,
        time_ms: i64,
    ) -> Result<Answer, QueryRunError> {
        let root = self.root(source)?;
        let snapshot = self.snapshot();
        self.compiled
            .note_evaluation(root, time_ms, snapshot.views());
        if let Some(answer) = self.compiled.cached(root, time_ms, &snapshot) {
            return Ok(answer);
        }
        let started = std::time::Instant::now();
        let metrics = self.compiled.metrics_index(query);
        let answer = self.run_on_worker(root, metrics, time_ms, None).await;
        if let Some(index) = metrics {
            let metrics = &self.compiled.metrics()[index].1;
            metrics.latency.observe(started.elapsed().as_secs_f64());
        }
        answer
    }

    /// Answers `query`, resolved to `source`, at every time of `times_ms`,
    /// the steps in parallel on the query workers; unanswered if any step
    /// is.
    pub(crate) async fn range(
        &self,
        source: &AnswerSource,
        query: &str,
        times_ms: impl Iterator<Item = i64>,
    ) -> Result<Vec<(i64, Answer)>, QueryRunError> {
        use futures::StreamExt;
        let root = self.root(source)?;
        let started = std::time::Instant::now();
        let metrics = self.compiled.metrics_index(query);
        // Every step reads the same snapshot, so the raw data they share is
        // converted once ([`asap_storage_engine::RawReads`]).
        let snapshot = self.snapshot();
        // The steps the result cache answers; only the others run.
        let cached: Vec<(i64, Option<Answer>)> = times_ms
            .map(|time_ms| (time_ms, self.compiled.cached(root, time_ms, &snapshot)))
            .collect();
        let from_cache = cached.iter().filter(|(_, hit)| hit.is_some()).count();
        if let Some(&(end_ms, _)) = cached.last() {
            self.compiled
                .note_evaluation(root, end_ms, snapshot.views());
        }
        // At most the plan's steps in flight (one per query worker), so a long
        // range neither floods the workers' queue nor starves instant queries; the client
        // going away drops the rest unrun. Every step runs even when one fails:
        // with `final_query_results_cached` the plan keeps a step's inputs only
        // for the refresh interval, so the older steps of a span are answered
        // from the result cache, and a request whose older steps are not cached
        // yet (the first span after a start) still caches the steps it can
        // answer; a dashboard refreshing the range fills the cache within one
        // span.
        let results: Vec<Result<_, QueryRunError>> = futures::stream::iter(cached)
            .map(|(time_ms, hit)| {
                let snapshot = snapshot.clone();
                async move {
                    let samples = match hit {
                        Some(samples) => samples,
                        None => {
                            self.run_on_worker(root, metrics, time_ms, Some(snapshot))
                                .await?
                        }
                    };
                    Ok::<_, QueryRunError>((time_ms, samples))
                }
            })
            .buffered(self.range_steps_in_flight)
            .collect()
            .await;
        let steps: Vec<_> = results.into_iter().collect::<Result<_, _>>()?;
        if let Some(index) = metrics {
            let metrics = &self.compiled.metrics()[index].1;
            metrics
                .range_latency
                .observe(started.elapsed().as_secs_f64());
            metrics
                .range_steps_cached
                .fetch_add(from_cache as u64, Ordering::Relaxed);
            metrics
                .range_steps
                .fetch_add(steps.len() as u64, Ordering::Relaxed);
        }
        Ok(steps)
    }

    /// The newest published snapshot, for the steps of one range request
    /// (and for tests, through asapdb-server's `EngineHandle::snapshot`).
    #[doc(hidden)]
    pub fn snapshot(&self) -> Arc<Snapshot> {
        Arc::new(self.compiled.snapshot(&self.snapshots))
    }

    /// Runs `root` at `time_ms` on a worker, over `range_step`'s snapshot
    /// (one step of a range query) or the newest; `metrics` indexes the
    /// query's measurements. A step whose future is dropped before a worker
    /// takes it (the range failed or its client went away) is not run.
    async fn run_on_worker(
        &self,
        root: PhysicalASAPNodeId,
        metrics: Option<usize>,
        time_ms: i64,
        range_step: Option<Arc<Snapshot>>,
    ) -> Result<Answer, QueryRunError> {
        let stopped = || {
            QueryRunError::Execution(
                "the data plane that owns the query workers was dropped".into(),
            )
        };
        let (reply, answer) = oneshot::channel();
        self.queries
            .send(WorkerMessage::Run(QueryJob {
                root,
                metrics,
                time_ms,
                range_step,
                reply,
            }))
            .map_err(|_| stopped())?;
        answer.await.map_err(|_| stopped())?
    }

    /// The plan the queries were compiled from (outside this crate, read
    /// only by asapdb-server's installer tests).
    #[doc(hidden)]
    pub fn plan(&self) -> PlanId {
        self.plan
    }

    /// The compiled queries.
    pub fn compiled(&self) -> &CompiledQueries {
        &self.compiled
    }

    /// For tests: the `query-N` workers it runs.
    #[doc(hidden)]
    pub fn workers(&self) -> usize {
        self.workers
    }

    /// For tests: the most steps of one range request it runs at once.
    #[doc(hidden)]
    pub fn range_steps_in_flight(&self) -> usize {
        self.range_steps_in_flight
    }
}

/// The owner of the `query-N` workers of the installed plan: exactly one
/// per install, returned by [`crate::QueryEngine::install`], and not
/// `Clone`. The workers do not exit when the routes drop their handles,
/// since any handle kept elsewhere holds their channel open; the owner
/// stops them. Dropped, it tells every worker to stop without waiting;
/// [`Self::stop_and_wait`] also waits until every worker has exited.
/// Everything else gets an [`InstalledQueries`] handle, which sends
/// queries but cannot stop the workers or keep them running.
///
/// A handle cannot stop the workers:
///
/// ```compile_fail,E0599
/// fn stop(queries: &asap_query_engine::InstalledQueries) {
///     queries.stop_and_wait(std::time::Duration::from_secs(1));
/// }
/// ```
///
/// and there is one owner:
///
/// ```compile_fail,E0599
/// use asap_query_engine::QueryThreads;
/// fn second_owner(threads: QueryThreads) -> (QueryThreads, QueryThreads) {
///     (threads.clone(), threads)
/// }
/// ```
#[must_use = "dropping the owner stops the query workers at once"]
pub struct QueryThreads {
    /// The workers' channel, on which the owner sends each worker its stop,
    /// queued behind the queries sent before.
    worker_messages: Sender<WorkerMessage>,
    workers: Vec<JoinHandle<()>>,
    /// Gets `()` from each worker as it exits. A worker that panicked
    /// outside a query run drops its sender without sending; as each worker
    /// holds its own sender, a receive then fails only once all the other
    /// workers have exited too. In a mutex only so that the owner is
    /// `Sync`, as the data plane holding it is shared by reference.
    exited: Mutex<Receiver<()>>,
}

impl QueryThreads {
    /// Tells every worker to stop once the queries queued before are
    /// answered. A query sent later is never run: it is answered with an
    /// error once the last worker has exited.
    fn stop(&self) {
        for _ in &self.workers {
            let _ = self.worker_messages.send(WorkerMessage::Stop);
        }
    }

    /// Stops the workers ([`Self::stop`]) and waits up to `timeout` for
    /// every one to exit. True then: no `query-N` thread runs any more.
    /// False on timeout, or when a worker panicked outside a query run. It
    /// takes the owner, so it runs once.
    pub fn stop_and_wait(mut self, timeout: Duration) -> bool {
        self.stop();
        let deadline = Instant::now() + timeout;
        let exited = self.exited.get_mut().unwrap_or_else(|e| e.into_inner());
        let all_exited = self.workers.iter().all(|_| {
            exited
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .is_ok()
        });
        // Once they have reported, the workers only return.
        all_exited
            && std::mem::take(&mut self.workers)
                .into_iter()
                .all(|worker| worker.join().is_ok())
    }
}

impl Drop for QueryThreads {
    /// Stops the workers ([`Self::stop`]) without waiting: dropping may run
    /// on a thread that serves requests, which must not wait behind a long
    /// query.
    fn drop(&mut self) {
        self.stop();
    }
}

/// What a worker reads from its channel.
enum WorkerMessage {
    Run(QueryJob),
    /// Exit; sent once per worker by [`QueryThreads`].
    Stop,
}

/// One query for a worker thread.
struct QueryJob {
    root: PhysicalASAPNodeId,
    /// The query's measurements in [`CompiledQueries::metrics`], if planned.
    metrics: Option<usize>,
    time_ms: i64,
    /// One step of a range query, and the snapshot every step reads.
    range_step: Option<Arc<Snapshot>>,
    reply: Reply<Answer>,
}

/// Starts `threads` workers `query-0`, `query-1`, …, each running one query
/// at a time to completion from `jobs`, until it reads a stop, and then
/// sending `()` on `exited`; more queries wait in `jobs`.
fn spawn_query_workers(
    compiled: Arc<CompiledQueries>,
    snapshots: Snapshots,
    jobs: Receiver<WorkerMessage>,
    exited: Sender<()>,
    threads: usize,
) -> std::io::Result<Vec<JoinHandle<()>>> {
    let jobs = Arc::new(Mutex::new(jobs));
    (0..threads).map(|index| {
        let (compiled, snapshots, jobs, exited) =
            (compiled.clone(), snapshots.clone(), jobs.clone(), exited.clone());
        std::thread::Builder::new()
            .name(format!("query-{index}"))
            .spawn(move || {
                loop {
                    let message = jobs.lock().unwrap_or_else(|e| e.into_inner()).recv();
                    let job = match message {
                        Ok(WorkerMessage::Run(job)) => job,
                        // The owner never closes the channel before its stops,
                        // so a closed channel means the owner is gone too.
                        Ok(WorkerMessage::Stop) | Err(_) => break,
                    };
                    // Nobody waits for it any more (a failed range, a client
                    // that went away).
                    if job.reply.is_closed() {
                        continue;
                    }
                    let timer = Timer::start();
                    let metrics = job.metrics.map(|index| &compiled.metrics()[index]);
                    // A bug in one run must not take the worker down: it
                    // answers that run with the error and keeps serving.
                    let answer = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let snapshot = match &job.range_step {
                            Some(snapshot) => snapshot.clone(),
                            None => Arc::new(compiled.snapshot(&snapshots)),
                        };
                        compiled.evaluate(job.root, job.time_ms, &snapshot)
                    }))
                    .unwrap_or_else(|panic| {
                        let reason = panic
                            .downcast_ref::<&str>()
                            .map(ToString::to_string)
                            .or_else(|| panic.downcast_ref::<String>().cloned())
                            .unwrap_or_default();
                        let query = metrics.map_or("", |(query, _)| query.as_str());
                        tracing::error!(query, root = job.root, time_ms = job.time_ms, %reason, "query run panicked");
                        Err(QueryRunError::Execution(format!("the query run panicked: {reason}")))
                    });
                    if let Some((_, metrics)) = metrics {
                        match job.range_step {
                            None => metrics.run.record(timer),
                            Some(_) => metrics.range_step_run.record(timer),
                        };
                    }
                    let _ = job.reply.send(answer);
                }
                let _ = exited.send(());
            })
    })
    .collect()
}
