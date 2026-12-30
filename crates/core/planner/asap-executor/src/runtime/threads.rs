//! The threads runs use at once, within the limit of the pool they run on
//! ([`ThreadLimit`]). A worker holds one [`ThreadSlot`] while it computes a
//! run; an aggregate of the run may borrow the slots no worker needs.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

/// The most threads that compute at once on one pool of workers: a query
/// engine's query workers, or an ingest engine's close-time workers.
pub struct ThreadLimit {
    slots: Mutex<Slots>,
    freed: Condvar,
    /// The calling thread's CPU time so far, in nanoseconds.
    thread_cpu_ns: fn() -> u64,
}

struct Slots {
    free: usize,
    /// Workers waiting in [`ThreadLimit::enter`].
    waiting: usize,
}

/// One thread computing under a [`ThreadLimit`], until dropped.
pub struct ThreadSlot {
    limit: Arc<ThreadLimit>,
    /// CPU time other threads used for this one's run.
    helper_cpu_ns: AtomicU64,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl ThreadLimit {
    /// At most `threads` (at least 1) at once; `thread_cpu_ns` reads the
    /// calling thread's CPU time, for [`ThreadSlot::helper_cpu_ns`].
    pub fn new(threads: usize, thread_cpu_ns: fn() -> u64) -> Arc<Self> {
        Arc::new(Self {
            slots: Mutex::new(Slots {
                free: threads.max(1),
                waiting: 0,
            }),
            freed: Condvar::new(),
            thread_cpu_ns,
        })
    }

    /// The calling worker's slot for one run, waiting while every slot is
    /// taken. Threads helping an aggregate give theirs up first: each
    /// leaves after its current task when a worker waits here.
    pub fn enter(self: &Arc<Self>) -> ThreadSlot {
        let mut slots = lock(&self.slots);
        slots.waiting += 1;
        while slots.free == 0 {
            slots = self
                .freed
                .wait(slots)
                .unwrap_or_else(PoisonError::into_inner);
        }
        slots.waiting -= 1;
        slots.free -= 1;
        self.slot()
    }

    fn slot(self: &Arc<Self>) -> ThreadSlot {
        ThreadSlot {
            limit: self.clone(),
            helper_cpu_ns: AtomicU64::new(0),
        }
    }

    /// Up to `most` free slots, without waiting; none while a worker waits.
    fn take_idle(self: &Arc<Self>, most: usize) -> Vec<ThreadSlot> {
        let mut slots = lock(&self.slots);
        let taken = if slots.waiting > 0 {
            0
        } else {
            slots.free.min(most)
        };
        slots.free -= taken;
        (0..taken).map(|_| self.slot()).collect()
    }

    fn worker_waits(&self) -> bool {
        lock(&self.slots).waiting > 0
    }
}

impl Drop for ThreadSlot {
    fn drop(&mut self) {
        lock(&self.limit.slots).free += 1;
        self.limit.freed.notify_one();
    }
}

impl ThreadSlot {
    /// CPU time other threads used for this slot's run so far, in
    /// nanoseconds: what a caller measuring its own thread adds.
    pub fn helper_cpu_ns(&self) -> u64 {
        self.helper_cpu_ns.load(Ordering::Relaxed)
    }

    /// `run` on each of `tasks`: on the calling thread and, while the pool
    /// has idle threads, on up to `threads - 1` more. The results are in
    /// the tasks' order, so they do not depend on how many threads ran. A
    /// panic of a task is resumed here.
    pub(crate) fn run_all<T: Send, R: Send>(
        &self,
        threads: usize,
        tasks: Vec<T>,
        run: impl Fn(T) -> R + Sync,
    ) -> Vec<R> {
        let count = tasks.len();
        let results: Mutex<Vec<Option<R>>> = Mutex::new((0..count).map(|_| None).collect());
        let queue = Mutex::new(tasks.into_iter().enumerate());
        // Runs the next task; `false` when none is left.
        let run_next = || {
            let Some((index, task)) = lock(&queue).next() else {
                return false;
            };
            let result = run(task);
            lock(&results)[index] = Some(result);
            true
        };
        std::thread::scope(|scope| {
            let helpers: Vec<_> = self
                .limit
                .take_idle(threads.min(count).saturating_sub(1))
                .into_iter()
                .filter_map(|slot| {
                    // A thread the system refuses leaves its tasks to the others.
                    std::thread::Builder::new()
                        .name("aggregate".into())
                        .spawn_scoped(scope, || {
                            let slot = slot;
                            let clock = slot.limit.thread_cpu_ns;
                            let start = clock();
                            while !slot.limit.worker_waits() && run_next() {}
                            self.helper_cpu_ns
                                .fetch_add(clock().saturating_sub(start), Ordering::Relaxed);
                        })
                        .ok()
                })
                .collect();
            while run_next() {}
            for helper in helpers {
                if let Err(panic) = helper.join() {
                    std::panic::resume_unwind(panic);
                }
            }
        });
        results
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
            .into_iter()
            .map(|result| result.expect("every task ran"))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    /// Runs of several workers that each ask for more threads than the pool
    /// has never compute on more threads than its limit, use more than one
    /// each when the pool is idle, and give every slot back.
    #[test]
    fn threads_at_once_stay_within_the_limit() {
        const LIMIT: usize = 4;
        let limit = ThreadLimit::new(LIMIT, || 0);
        let (computing, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let task = |task: usize| {
            most.fetch_max(
                computing.fetch_add(1, Ordering::SeqCst) + 1,
                Ordering::SeqCst,
            );
            std::thread::sleep(Duration::from_millis(2));
            computing.fetch_sub(1, Ordering::SeqCst);
            task * 2
        };
        let expected: Vec<usize> = (0..16).map(|task| task * 2).collect();
        // One run on an idle pool uses all of it.
        let slot = limit.enter();
        assert_eq!(slot.run_all(16, (0..16).collect(), task), expected);
        assert_eq!(most.load(Ordering::SeqCst), LIMIT);
        drop(slot);
        // Twice as many workers as slots.
        std::thread::scope(|scope| {
            for _ in 0..2 * LIMIT {
                scope.spawn(|| {
                    for _ in 0..4 {
                        let slot = limit.enter();
                        assert_eq!(slot.run_all(16, (0..16).collect(), task), expected);
                    }
                });
            }
        });
        assert_eq!(most.load(Ordering::SeqCst), LIMIT);
        assert_eq!(lock(&limit.slots).free, LIMIT);
    }

    /// A worker that starts a run while an aggregate uses every thread gets
    /// one after a task, not after the whole aggregate.
    #[test]
    fn a_waiting_worker_gets_a_helpers_thread() {
        let limit = ThreadLimit::new(2, || 0);
        let slot = limit.enter();
        let done = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            let (started, both_started) = std::sync::mpsc::channel();
            let waiting = limit.clone();
            let done = &done;
            scope.spawn(move || {
                both_started.recv().unwrap();
                let _slot = waiting.enter();
                assert!(done.load(Ordering::SeqCst) < 40, "waited for every task");
            });
            slot.run_all(2, (0..40).collect(), |task: usize| {
                if task == 1 {
                    started.send(()).unwrap();
                }
                std::thread::sleep(Duration::from_millis(5));
                done.fetch_add(1, Ordering::SeqCst);
            });
        });
    }

    /// A task's panic reaches the caller, and the slots come back.
    #[test]
    fn a_panic_on_a_helper_reaches_the_caller() {
        let limit = ThreadLimit::new(3, || 0);
        let slot = limit.enter();
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            slot.run_all(3, (0..8).collect(), |task: usize| {
                std::thread::sleep(Duration::from_millis(1));
                assert_ne!(task, 5, "task five");
            })
        }))
        .unwrap_err();
        assert!(panic
            .downcast_ref::<String>()
            .unwrap()
            .contains("task five"));
        drop(slot);
        assert_eq!(lock(&limit.slots).free, 3);
    }
}
