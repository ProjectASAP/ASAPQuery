//! The `query-N` workers: each runs one query to completion over the
//! newest published snapshot, so a query never waits for ingestion. A
//! run's output stream is not `Send`, so a run never moves between
//! threads.

use std::sync::atomic::Ordering;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};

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

/// The installed plan's compiled queries and the `query-N` workers that
/// run them.
#[derive(Clone)]
pub struct InstalledQueries {
    /// The plan the queries were compiled from.
    plan: PlanId,
    /// Queries for the worker threads.
    queries: Sender<QueryJob>,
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
    /// queries, over the snapshots `snapshots` reads.
    pub(crate) fn start(
        plan: PlanId,
        compiled: CompiledQueries,
        snapshots: Snapshots,
        parallelism: &QueryParallelism,
    ) -> std::io::Result<Self> {
        let workers = (parallelism.workers as usize).max(1);
        let range_steps_in_flight = (parallelism.range_steps_in_flight as usize).max(1);
        let compiled = Arc::new(compiled);
        let (queries, jobs) = channel::<QueryJob>();
        spawn_query_workers(compiled.clone(), snapshots.clone(), jobs, workers)?;
        Ok(Self {
            plan,
            queries,
            compiled,
            workers,
            range_steps_in_flight,
            snapshots,
        })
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

    /// The last evaluation time at or before `time_ms` that is ready: a
    /// multiple of `interval_ms` for which everything the query resolved to
    /// `source` reads has arrived and is stored. `None` while there is none.
    pub(crate) fn last_ready_time_ms(
        &self,
        source: &AnswerSource,
        interval_ms: i64,
        time_ms: i64,
    ) -> Result<Option<i64>, QueryRunError> {
        let root = self.root(source)?;
        let complete_through_ms = self.compiled.complete_through_ms(root, &self.snapshot());
        Ok(
            complete_through_ms
                .map(|through_ms| at_or_before(through_ms.min(time_ms), interval_ms)),
        )
    }

    /// The first evaluation time after `unanswered_ms` that the query
    /// resolved to `source` can be answered for; `None` if the last ready one
    /// cannot. Data is dropped oldest first, so this searches for the time
    /// from which on the answers work, and runs the query at each time it
    /// tries: about 10 runs for an hour of 5 s intervals.
    pub(crate) async fn first_answerable_after_ms(
        &self,
        source: &AnswerSource,
        interval_ms: i64,
        unanswered_ms: i64,
    ) -> Option<i64> {
        let root = self.root(source).ok()?;
        let snapshot = self.snapshot();
        let can_answer = |time_ms| {
            let snapshot = snapshot.clone();
            async move {
                self.compiled.cached(root, time_ms, &snapshot).is_some()
                    || self
                        .run_on_worker(root, None, time_ms, Some(snapshot))
                        .await
                        .is_ok()
            }
        };
        let mut unanswered_ms = unanswered_ms;
        let mut answered_ms = self
            .last_ready_time_ms(source, interval_ms, i64::MAX)
            .ok()??;
        if answered_ms <= unanswered_ms || !can_answer(answered_ms).await {
            return None;
        }
        while answered_ms - unanswered_ms > interval_ms {
            let middle_ms = at_or_before(
                unanswered_ms + (answered_ms - unanswered_ms) / 2,
                interval_ms,
            );
            if can_answer(middle_ms).await {
                answered_ms = middle_ms;
            } else {
                unanswered_ms = middle_ms;
            }
        }
        Some(answered_ms)
    }

    /// Answers `query`, resolved to `source`, at every time of `times_ms`,
    /// the steps in parallel on the query workers; unanswered if any step
    /// is, with the error of the last such step, so that a range starting
    /// after it has an answer.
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
        if let Some(Err(error)) = results.iter().rfind(|step| step.is_err()) {
            return Err(error.clone());
        }
        let steps: Vec<_> = results.into_iter().flatten().collect();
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
    /// (and for tests, through asap-data-plane-server's `EngineHandle::snapshot`).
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
        let stopped = || QueryRunError::Execution("the query workers have stopped".into());
        let (reply, answer) = oneshot::channel();
        self.queries
            .send(QueryJob {
                root,
                metrics,
                time_ms,
                range_step,
                reply,
            })
            .map_err(|_| stopped())?;
        answer.await.map_err(|_| stopped())?
    }

    /// The plan the queries were compiled from (outside this crate, read
    /// only by asap-data-plane-server's installer tests).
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

/// The last multiple of `interval_ms` at or before `time_ms`.
pub(crate) fn at_or_before(time_ms: i64, interval_ms: i64) -> i64 {
    time_ms - time_ms.rem_euclid(interval_ms)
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
/// at a time to completion from `jobs`; more queries wait in `jobs`.
fn spawn_query_workers(
    compiled: Arc<CompiledQueries>,
    snapshots: Snapshots,
    jobs: Receiver<QueryJob>,
    threads: usize,
) -> std::io::Result<()> {
    let jobs = Arc::new(Mutex::new(jobs));
    for index in 0..threads {
        let (compiled, snapshots, jobs) = (compiled.clone(), snapshots.clone(), jobs.clone());
        std::thread::Builder::new()
            .name(format!("query-{index}"))
            .spawn(move || loop {
                let job = match jobs.lock().unwrap_or_else(|e| e.into_inner()).recv() {
                    Ok(job) => job,
                    Err(_) => break,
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
            })?;
    }
    Ok(())
}
