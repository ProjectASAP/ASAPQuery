//! Forward mode (`--raw-store-url`, docs/design/demo-plan.md §10.1): every
//! Remote Write request the data plane accepts is also delivered, unchanged,
//! to a raw store (a VictoriaMetrics single-node), so queries the plan does
//! not answer can be proxied to it.
//!
//! A request is acknowledged (204) only once the engine has admitted its
//! samples and its body is queued for the raw store. The queue is bounded in
//! bytes (bodies in flight included); when it is full the request is refused
//! with 503 before the engine sees it, so a sender's retry never duplicates
//! samples in either store. Queued bodies are delivered by a few workers on
//! their own thread and retried until the raw store accepts them (2xx), with
//! an exponential backoff on 429, 5xx, timeouts and connection errors. Any
//! other answer (a 4xx: the raw store will never accept that body) drops the
//! body and counts it. The queue is in memory: a crash loses at most the
//! bytes queued.
//!
//! The `raw-forward` thread has one owner ([`RawForwardThread`]), which
//! stops it; the routes hold [`RawForwarder`] handles, which queue bodies
//! but neither stop the thread nor keep it running. A stop with a deadline
//! tries each body still queued once more until then; what is left at the
//! deadline is abandoned, logged and counted.

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::Notify;

/// How raw samples are forwarded.
#[derive(Debug, Clone)]
pub struct RawForwardOptions {
    /// Base URL of the raw store; bodies go to `{url}/api/v1/write`.
    pub url: String,
    /// Bytes of request bodies queued or in flight beyond which writes are
    /// refused with 503.
    pub max_queued_bytes: u64,
    /// Requests delivered at once.
    pub concurrency: usize,
    /// Bound on one delivery attempt.
    pub timeout: Duration,
}

impl RawForwardOptions {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into().trim_end_matches('/').to_string(),
            max_queued_bytes: 256 << 20,
            concurrency: 4,
            timeout: Duration::from_secs(30),
        }
    }
}

/// The forwarder's counters, exported on `/metrics` and the status JSON.
#[derive(Default)]
struct Counters {
    queued_bytes: AtomicU64,
    queued_requests: AtomicU64,
    delivered: AtomicU64,
    delivered_bytes: AtomicU64,
    retried: AtomicU64,
    dropped: AtomicU64,
    refused: AtomicU64,
    abandoned: AtomicU64,
    abandoned_bytes: AtomicU64,
}

struct Shared {
    options: RawForwardOptions,
    queue: Mutex<VecDeque<Bytes>>,
    ready: Notify,
    counters: Counters,
    /// Set once by the owner's stop: no body is taken any more, and the
    /// workers try each queued body once until the queue is empty or this
    /// instant passes.
    stop_deadline: OnceLock<Instant>,
    /// Notified once by the owner, after it set `stop_deadline`.
    stop_requested: Notify,
    /// Notified (every waiter) by the thread once it has seen the stop:
    /// cuts a worker's retry backoff short.
    stop_seen: Notify,
}

/// A handle to the `raw-forward` thread: queues accepted Remote Write
/// bodies for delivery to the raw store and reads the counters. Only the
/// thread's owner, [`RawForwardThread`], stops it, and a handle does not
/// keep it running: once the owner is gone, a body still queued is never
/// delivered.
#[derive(Clone)]
pub struct RawForwarder {
    shared: Arc<Shared>,
}

/// The owner of the `raw-forward` thread, which delivers the bodies the
/// [`RawForwarder`] handles queue: exactly one per forwarder, and not
/// `Clone`. Dropped, it stops the thread without waiting, abandoning the
/// bodies still queued or in flight; [`Self::stop_and_wait`] first tries
/// each of them once within its timeout.
///
/// A handle cannot stop the thread:
///
/// ```compile_fail,E0599
/// fn stop(forwarder: &asap_ingest_engine::RawForwarder) {
///     forwarder.stop_and_wait(std::time::Duration::from_secs(1));
/// }
/// ```
///
/// and there is one owner:
///
/// ```compile_fail,E0599
/// use asap_ingest_engine::RawForwardThread;
/// fn second_owner(thread: RawForwardThread) -> (RawForwardThread, RawForwardThread) {
///     (thread.clone(), thread)
/// }
/// ```
#[must_use = "dropping the owner stops the raw-forward thread at once"]
pub struct RawForwardThread {
    handle: RawForwarder,
    /// `None` once [`Self::stop_and_wait`] has taken it.
    thread: Option<JoinHandle<()>>,
    /// Gets `()` when the thread is about to exit; disconnected without it
    /// when the thread panicked. In a mutex only so that the owner is
    /// `Sync`, as the data plane holding it is shared by reference.
    exited: Mutex<Receiver<()>>,
}

/// Room reserved in the queue for one body; released unless committed.
pub struct Reservation<'a> {
    forwarder: &'a RawForwarder,
    bytes: u64,
    committed: bool,
}

impl Reservation<'_> {
    /// Queues `body` (of the reserved size) for delivery; once the owner
    /// has stopped the thread, counts it abandoned instead.
    pub fn commit(mut self, body: Bytes) {
        self.committed = true;
        let shared = &self.forwarder.shared;
        // Under the queue lock, so the stop's final drain, which takes the
        // same lock after setting `stop_deadline`, either takes this body
        // or this check sees the stop; and counted before a worker can pop
        // and settle it.
        let mut queue = shared.queue.lock().unwrap_or_else(|e| e.into_inner());
        shared
            .counters
            .queued_requests
            .fetch_add(1, Ordering::SeqCst);
        if shared.stop_deadline.get().is_some() {
            drop(queue);
            shared.settle(self.bytes, false);
            return;
        }
        queue.push_back(body);
        drop(queue);
        shared.ready.notify_one();
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.forwarder
                .shared
                .counters
                .queued_bytes
                .fetch_sub(self.bytes, Ordering::SeqCst);
        }
    }
}

impl RawForwardThread {
    /// Starts `options.concurrency` delivery workers on the `raw-forward`
    /// thread and returns its owner.
    pub fn start(options: RawForwardOptions) -> std::io::Result<Self> {
        let shared = Arc::new(Shared {
            options,
            queue: Mutex::new(VecDeque::new()),
            ready: Notify::new(),
            counters: Counters::default(),
            stop_deadline: OnceLock::new(),
            stop_requested: Notify::new(),
            stop_seen: Notify::new(),
        });
        let worker_shared = shared.clone();
        let (exiting, exited) = channel::<()>();
        let thread = std::thread::Builder::new()
            .name("raw-forward".into())
            .spawn(move || {
                let shared = worker_shared;
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("a current-thread runtime");
                runtime.block_on(async {
                    let client = reqwest::Client::builder()
                        .timeout(shared.options.timeout)
                        .build()
                        .expect("reqwest client with only a timeout set");
                    let workers: Vec<_> = (0..shared.options.concurrency.max(1))
                        .map(|_| tokio::spawn(deliver(shared.clone(), client.clone())))
                        .collect();
                    shared.stop_requested.notified().await;
                    let deadline = *shared.stop_deadline.get().expect("set before the notify");
                    // Wakes the idle workers, which then see the stop, and
                    // the ones backing off, which try their body once more.
                    shared.ready.notify_waiters();
                    shared.stop_seen.notify_waiters();
                    let flushed = async {
                        for worker in workers {
                            let _ = worker.await;
                        }
                    };
                    let _ = tokio::time::timeout_at(deadline.into(), flushed).await;
                });
                // Cancels the workers still delivering at the deadline,
                // without waiting for a DNS lookup on the blocking pool.
                runtime.shutdown_background();
                let untried =
                    std::mem::take(&mut *shared.queue.lock().unwrap_or_else(|e| e.into_inner()));
                for body in untried {
                    shared.settle(body.len() as u64, false);
                }
                let abandoned = shared.counters.abandoned.load(Ordering::Relaxed);
                if abandoned > 0 {
                    tracing::warn!(
                        requests = abandoned,
                        bytes = shared.counters.abandoned_bytes.load(Ordering::Relaxed),
                        "raw-forward stopped; Remote Write bodies not delivered to the raw store"
                    );
                }
                let _ = exiting.send(());
            })?;
        Ok(Self {
            handle: RawForwarder { shared },
            thread: Some(thread),
            exited: Mutex::new(exited),
        })
    }

    /// A handle to the thread, for the routes that queue bodies.
    pub fn handle(&self) -> &RawForwarder {
        &self.handle
    }

    /// Tells the thread to stop by `deadline`: handles take no more
    /// bodies, and the workers try each queued body once until then. Only
    /// the first call's deadline counts.
    fn stop(&self, deadline: Instant) {
        let shared = &self.handle.shared;
        let _ = shared.stop_deadline.set(deadline);
        // A stored permit: the thread sees it even if it is not waiting yet.
        shared.stop_requested.notify_one();
    }

    /// Stops the thread ([`Self::stop`]), giving the queued bodies until
    /// shortly before `timeout`, and waits up to `timeout` for it to exit.
    /// True then: the `raw-forward` thread no longer runs. False on timeout
    /// or when the thread panicked. It takes the owner, so it runs once.
    pub fn stop_and_wait(mut self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        self.stop(deadline - EXIT_MARGIN.min(timeout));
        let exited = self
            .exited
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .is_ok();
        let thread = self.thread.take().expect("taken only here");
        // Once it has reported, the thread only returns.
        exited && thread.join().is_ok()
    }
}

/// How long before its deadline [`RawForwardThread::stop_and_wait`] stops
/// trying the queued bodies, so the thread can cancel the deliveries left
/// and exit in time.
const EXIT_MARGIN: Duration = Duration::from_millis(50);

impl Drop for RawForwardThread {
    /// Stops the thread ([`Self::stop`]) at once and without waiting.
    fn drop(&mut self) {
        self.stop(Instant::now());
    }
}

impl Shared {
    /// Counts a queued body of `bytes` out of the queue: delivered (or
    /// dropped as rejected) when `done`, abandoned otherwise.
    fn settle(&self, bytes: u64, done: bool) {
        let c = &self.counters;
        c.queued_bytes.fetch_sub(bytes, Ordering::SeqCst);
        c.queued_requests.fetch_sub(1, Ordering::SeqCst);
        if !done {
            c.abandoned.fetch_add(1, Ordering::Relaxed);
            c.abandoned_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }
}

impl RawForwarder {
    /// Reserves room for a body of `bytes`; `None` once the owner has
    /// stopped the thread, and when the queue is full (that refusal is
    /// counted). An empty queue always takes one body, so a bound smaller
    /// than one request cannot refuse it forever.
    pub fn reserve(&self, bytes: u64) -> Option<Reservation<'_>> {
        if self.shared.stop_deadline.get().is_some() {
            return None;
        }
        let counters = &self.shared.counters;
        let max = self.shared.options.max_queued_bytes;
        let mut current = counters.queued_bytes.load(Ordering::SeqCst);
        loop {
            let total = current.saturating_add(bytes);
            if current > 0 && total > max {
                counters.refused.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            match counters.queued_bytes.compare_exchange(
                current,
                total,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    return Some(Reservation {
                        forwarder: self,
                        bytes,
                        committed: false,
                    })
                }
                Err(now) => current = now,
            }
        }
    }

    /// The raw store's base URL.
    pub fn url(&self) -> &str {
        &self.shared.options.url
    }

    /// The counters as JSON, for `/api/v1/status/asap`.
    pub fn status(&self) -> serde_json::Value {
        let c = &self.shared.counters;
        serde_json::json!({
            "url": self.shared.options.url,
            "queued_bytes": c.queued_bytes.load(Ordering::Relaxed),
            "queued_requests": c.queued_requests.load(Ordering::Relaxed),
            "delivered_requests": c.delivered.load(Ordering::Relaxed),
            "delivered_bytes": c.delivered_bytes.load(Ordering::Relaxed),
            "retried_attempts": c.retried.load(Ordering::Relaxed),
            "dropped_requests": c.dropped.load(Ordering::Relaxed),
            "refused_writes": c.refused.load(Ordering::Relaxed),
            "abandoned_requests": c.abandoned.load(Ordering::Relaxed),
            "abandoned_bytes": c.abandoned_bytes.load(Ordering::Relaxed),
        })
    }

    /// The counters in the Prometheus text format.
    pub fn render(&self, out: &mut String) {
        let c = &self.shared.counters;
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "# HELP asap_raw_forward_queued_bytes Remote Write bytes queued or in flight to the raw store.\n# TYPE asap_raw_forward_queued_bytes gauge\nasap_raw_forward_queued_bytes {}",
            load(&c.queued_bytes)
        );
        let _ = writeln!(
            out,
            "# HELP asap_raw_forward_queued_requests Remote Write requests queued or in flight to the raw store.\n# TYPE asap_raw_forward_queued_requests gauge\nasap_raw_forward_queued_requests {}",
            load(&c.queued_requests)
        );
        let _ = writeln!(
            out,
            "# HELP asap_raw_forward_requests_total Remote Write requests forwarded to the raw store, by outcome.\n# TYPE asap_raw_forward_requests_total counter"
        );
        for (outcome, value) in [
            ("delivered", load(&c.delivered)),
            ("dropped", load(&c.dropped)),
            ("abandoned", load(&c.abandoned)),
        ] {
            let _ = writeln!(
                out,
                "asap_raw_forward_requests_total{{outcome=\"{outcome}\"}} {value}"
            );
        }
        for (name, help, value) in [
            (
                "asap_raw_forward_retries_total",
                "Delivery attempts to the raw store that failed and were retried.",
                load(&c.retried),
            ),
            (
                "asap_raw_forward_delivered_bytes_total",
                "Remote Write bytes the raw store accepted.",
                load(&c.delivered_bytes),
            ),
            (
                "asap_raw_forward_abandoned_bytes_total",
                "Remote Write bytes not delivered because the forwarder stopped first.",
                load(&c.abandoned_bytes),
            ),
            (
                "asap_raw_forward_refused_writes_total",
                "Remote Write requests refused with 503 because the forward queue was full.",
                load(&c.refused),
            ),
        ] {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}"
            );
        }
    }
}

/// One delivery worker: takes the oldest queued body and delivers it,
/// retrying until the raw store accepts or rejects it. After the owner's
/// stop it tries each body once and returns once the queue is empty.
async fn deliver(shared: Arc<Shared>, client: reqwest::Client) {
    let url = format!("{}/api/v1/write", shared.options.url);
    while let Some(body) = next_body(&shared).await {
        let mut taken = Taken {
            shared: &shared,
            bytes: body.len() as u64,
            done: false,
        };
        let mut backoff = Duration::from_millis(100);
        loop {
            let attempt = client
                .post(&url)
                .header("Content-Encoding", "snappy")
                .header("Content-Type", "application/x-protobuf")
                .header("X-Prometheus-Remote-Write-Version", "0.1.0")
                .body(body.clone())
                .send()
                .await;
            let retry = match attempt {
                Ok(response) if response.status().is_success() => {
                    shared.counters.delivered.fetch_add(1, Ordering::Relaxed);
                    shared
                        .counters
                        .delivered_bytes
                        .fetch_add(body.len() as u64, Ordering::Relaxed);
                    false
                }
                Ok(response)
                    if response.status().as_u16() == 429 || response.status().is_server_error() =>
                {
                    true
                }
                Ok(response) => {
                    tracing::warn!(status = %response.status(), "raw store rejected a Remote Write body; dropped");
                    shared.counters.dropped.fetch_add(1, Ordering::Relaxed);
                    false
                }
                Err(error) => {
                    tracing::debug!(%error, "raw store unreachable; retrying");
                    true
                }
            };
            if !retry {
                taken.done = true;
                break;
            }
            if shared.stop_deadline.get().is_some() {
                break;
            }
            shared.counters.retried.fetch_add(1, Ordering::Relaxed);
            // A stop during the backoff ends it, so the body gets its last
            // attempt and the queued bodies theirs before the deadline.
            // Enabled before the check, so a stop between them is not missed.
            let mut stop_seen = std::pin::pin!(shared.stop_seen.notified());
            stop_seen.as_mut().enable();
            if shared.stop_deadline.get().is_none() {
                tokio::select! {
                    () = tokio::time::sleep(backoff) => {}
                    () = stop_seen => {}
                }
            }
            backoff = (backoff * 2).min(Duration::from_secs(5));
        }
    }
}

/// The oldest queued body; `None` once the owner has stopped the thread
/// and the queue is empty.
async fn next_body(shared: &Shared) -> Option<Bytes> {
    loop {
        // Enabled before the checks, so neither a commit nor the stop's
        // wake-up between them and the wait is missed.
        let mut ready = std::pin::pin!(shared.ready.notified());
        ready.as_mut().enable();
        let next = shared
            .queue
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front();
        if next.is_some() || shared.stop_deadline.get().is_some() {
            return next;
        }
        ready.await;
    }
}

/// A body a worker took from the queue. Dropped, it leaves the queue's
/// counters, as delivered or rejected when `done` is set and as abandoned
/// otherwise: also when the thread cancels its delivery at the deadline.
struct Taken<'a> {
    shared: &'a Shared,
    bytes: u64,
    done: bool,
}

impl Drop for Taken<'_> {
    fn drop(&mut self) {
        self.shared.settle(self.bytes, self.done);
    }
}
