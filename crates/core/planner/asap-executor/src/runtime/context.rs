use super::threads::ThreadSlot;
use crate::Error;
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex, PoisonError,
    },
    task::Waker,
};
/// Scope is part of an execution instance, never mutable state in a reusable plan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Scope {
    Ingestion {
        window_start_ms: i64,
        window_end_ms: i64,
    },
    Query {
        evaluation_time_ms: i64,
    },
}
#[derive(Clone, Debug)]
pub struct Limits {
    pub max_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_bytes: 64 * 1024 * 1024,
        }
    }
}
/// One run's cancellation and memory, shared by the threads computing it.
struct Control {
    cancelled: AtomicBool,
    bytes: AtomicUsize,
    peak: AtomicUsize,
    limits: Limits,
    waiters: Mutex<Vec<Waker>>,
}
impl Control {
    /// Replaces a reservation of `old` bytes by one of `new`.
    fn recharge(&self, old: usize, new: usize) -> Result<(), Error> {
        let mut before = self.bytes.load(Ordering::Relaxed);
        loop {
            let total = before
                .checked_sub(old)
                .and_then(|kept| kept.checked_add(new))
                .filter(|&total| total <= self.limits.max_bytes)
                .ok_or(Error::MemoryLimit)?;
            match self.bytes.compare_exchange_weak(
                before,
                total,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.peak.fetch_max(total, Ordering::Relaxed);
                    return Ok(());
                }
                Err(now) => before = now,
            }
        }
    }
}
#[derive(Clone)]
pub struct RunContext {
    pub scope: Scope,
    query_range: Option<(i64, i64)>,
    /// The data's declared bound on how late a raw row may arrive after a
    /// later row of its series, in ms (`DataArrival`'s
    /// `max_out_of_order_ms`); `None` when undeclared.
    max_out_of_order_ms: Option<u64>,
    /// The most threads one aggregate of this run may use, and the slot of
    /// the thread the run is on; `None`: that thread alone.
    aggregate_threads: Option<(usize, Arc<ThreadSlot>)>,
    control: Arc<Control>,
}
impl RunContext {
    pub fn new(scope: Scope, limits: Limits) -> Result<Self, Error> {
        if limits.max_bytes == 0 {
            return Err(Error::Invalid("execution limits must be positive".into()));
        }
        if matches!(&scope, Scope::Ingestion { window_start_ms, window_end_ms, .. } if window_start_ms > window_end_ms)
        {
            return Err(Error::Invalid("inverted ingestion window".into()));
        }
        Ok(Self {
            scope,
            query_range: None,
            max_out_of_order_ms: None,
            aggregate_threads: None,
            control: Arc::new(Control {
                cancelled: AtomicBool::new(false),
                bytes: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
                limits,
                waiters: Mutex::new(Vec::new()),
            }),
        })
    }
    /// Supply the outer range query bounds for PromQL `@ start()` / `@ end()`
    /// and for `@`-pinned calls, which are evaluated once at the query start.
    /// A range query run step by step must always supply them; without bounds
    /// each step is treated as its own instant query. For an instant query,
    /// supply the evaluation instant as both bounds.
    pub fn with_query_range(mut self, start_ms: i64, end_ms: i64) -> Result<Self, Error> {
        if start_ms > end_ms || !matches!(self.scope, Scope::Query { .. }) {
            return Err(Error::Invalid(
                "query range requires ordered bounds and query scope".into(),
            ));
        }
        self.query_range = Some((start_ms, end_ms));
        Ok(self)
    }
    pub(crate) fn query_range(&self) -> Option<(i64, i64)> {
        self.query_range
    }
    /// Declare that the raw rows this run reads arrive, in the order the
    /// data store returns them, at most `max_out_of_order_ms` behind a
    /// later row of their series: the data workload's
    /// `max_out_of_order_ms`. A counter build (rate, increase) then holds
    /// each row until the newest row of its series is more than the bound
    /// past it and folds the rows in time order: one series' rows at
    /// 10 s, 12 s, 11 s with a 5 s bound build the same state as rows at
    /// 10 s, 11 s, 12 s. Without it, a counter row not after its series'
    /// previous row is an operator error.
    pub fn with_max_out_of_order_ms(mut self, max_out_of_order_ms: u64) -> Self {
        self.max_out_of_order_ms = Some(max_out_of_order_ms);
        self
    }
    pub(crate) fn max_out_of_order_ms(&self) -> Option<u64> {
        self.max_out_of_order_ms
    }
    /// Let each grouped `SummaryAgg` and `SummaryMerge` of this run use up
    /// to `threads` threads: the run's own, which holds `slot`, and idle
    /// ones of `slot`'s pool ([`ThreadLimit`](super::ThreadLimit)). The
    /// output is the one a single thread computes, states included (but a
    /// KLL build's and a UnivMon merge's differ between runs on one thread
    /// too). Aggregates over few rows, with no group column, whose groups
    /// share state, or that need their input in time order stay on the
    /// run's thread, as all do without this.
    pub fn with_aggregate_threads(mut self, threads: usize, slot: Arc<ThreadSlot>) -> Self {
        self.aggregate_threads = (threads > 1).then_some((threads, slot));
        self
    }
    pub(crate) fn aggregate_threads(&self) -> Option<(usize, &ThreadSlot)> {
        self.aggregate_threads
            .as_ref()
            .map(|(threads, slot)| (*threads, &**slot))
    }
    pub(crate) fn max_bytes(&self) -> usize {
        self.control.limits.max_bytes
    }
    /// This run's context, evaluated at `evaluation_time_ms` instead: the
    /// same limits, cancellation, query range and `max_out_of_order_ms`.
    pub(crate) fn at_evaluation_time(&self, evaluation_time_ms: i64) -> Self {
        Self {
            scope: Scope::Query { evaluation_time_ms },
            ..self.clone()
        }
    }

    pub fn cancel(&self) {
        self.control.cancelled.store(true, Ordering::Relaxed);
        for waiter in std::mem::take(&mut *self.waiters()) {
            waiter.wake();
        }
    }
    /// The query's evaluation time (SQL `now()`); `None` in an ingestion run.
    pub fn evaluation_time_ms(&self) -> Option<i64> {
        match self.scope {
            Scope::Query {
                evaluation_time_ms, ..
            } => Some(evaluation_time_ms),
            Scope::Ingestion { .. } => None,
        }
    }
    pub fn is_cancelled(&self) -> bool {
        self.control.cancelled.load(Ordering::Relaxed)
    }
    /// Bytes reserved and not yet released: the Planner's own tests check
    /// that a finished run releases everything (`test-support`).
    #[cfg(any(test, feature = "test-support"))]
    pub fn retained_bytes(&self) -> usize {
        self.control.bytes.load(Ordering::Relaxed)
    }
    pub fn peak_bytes(&self) -> usize {
        self.control.peak.load(Ordering::Relaxed)
    }
    pub fn reserve(&self, bytes: usize) -> Result<Reservation, Error> {
        self.control.recharge(0, bytes)?;
        Ok(Reservation {
            bytes,
            control: self.control.clone(),
        })
    }
    fn waiters(&self) -> std::sync::MutexGuard<'_, Vec<Waker>> {
        self.control
            .waiters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
    pub(super) fn register(&self, waker: &Waker) {
        let mut waiters = self.waiters();
        if !waiters.iter().any(|old| old.will_wake(waker)) {
            waiters.push(waker.clone());
        }
    }
}
pub struct Reservation {
    bytes: usize,
    control: Arc<Control>,
}
impl Reservation {
    /// Adjust an operator-owned allocation without accumulating bookkeeping entries.
    pub fn resize(&mut self, bytes: usize) -> Result<(), Error> {
        // Often called with no change, once per merged state: the count the
        // run's threads share is then left alone.
        if bytes == self.bytes {
            return Ok(());
        }
        self.control.recharge(self.bytes, bytes)?;
        self.bytes = bytes;
        Ok(())
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        // Never fails: the run holds at least these bytes.
        self.control.bytes.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}
