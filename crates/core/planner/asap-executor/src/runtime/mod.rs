//! Per-run producers, the streams between nodes and resource ownership.
//! How each node of a DAG runs, by its `Lifetime`, is decided where the
//! DAG is walked (`crate::plan`), which builds a producer per run of a node.
use crate::values::error::{Error, NodeId};
use futures::{stream::LocalBoxStream, Stream};
use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    pin::Pin,
    rc::{Rc, Weak},
    sync::Arc,
    task::{Context, Poll, Waker},
};
mod context;
pub use context::{Limits, Reservation, RunContext, Scope};
mod threads;
pub use threads::{ThreadLimit, ThreadSlot};
pub type OutputStream<'a, V> = LocalBoxStream<'a, Result<V, Error>>;
/// Every root's batches of an ingestion run, in the order of its roots.
pub type IngestionOutputs<V> = Vec<Vec<SharedValue<V>>>;
/// An output owns its memory reservation even after it leaves the DAG's queue.
pub struct SharedValue<V> {
    value: Arc<V>,
    _reservation: Rc<Reservation>,
}
impl<V> Clone for SharedValue<V> {
    fn clone(&self) -> Self {
        Self {
            value: Arc::clone(&self.value),
            _reservation: Rc::clone(&self._reservation),
        }
    }
}
impl<V> std::ops::Deref for SharedValue<V> {
    type Target = V;
    fn deref(&self) -> &V {
        &self.value
    }
}
impl<V> SharedValue<V> {
    pub fn value(&self) -> &V {
        &self.value
    }
}

/// Every producer of one run, so a cancellation seen by one releases the
/// batches the others hold.
pub(crate) type RunProducers<'a, V> = Rc<RefCell<Vec<Weak<RefCell<Producer<'a, V>>>>>>;

/// One run of a node, read by its consumers in the run (one, for a leaf
/// read per consumer).
pub(crate) struct Producer<'a, V> {
    node: NodeId,
    operation: String,
    stream: Option<OutputStream<'a, V>>,
    size: Box<dyn Fn(&V) -> usize + 'a>,
    context: RunContext,
    /// At query time, a held node (`NodeRun::Held`) is computed to the end before
    /// any consumer reads it, and its batches stay charged to the run until
    /// every consumer has read them.
    hold_until_finished: bool,
    /// How many consumers subscribe to it in the run; its stream is dropped
    /// early only once all have subscribed and all have left.
    consumers: usize,
    /// The run's producers, this one included.
    run_producers: RunProducers<'a, V>,
    /// The batches each reader has not read yet, by reader.
    unread: BTreeMap<u64, VecDeque<SharedValue<V>>>,
    next_reader: u64,
    batches_polled: usize,
    /// The readers waiting for the next batch or the end.
    waiters: BTreeMap<u64, Waker>,
    finished: bool,
    failure: Option<Error>,
}
impl<'a, V> Producer<'a, V> {
    /// The producer of one run of node `node` (`operation`) over `stream`,
    /// read by `consumers` consumers, registered with the run's producers.
    /// `size` charges each output; `hold_until_finished` holds the output
    /// until the node finishes.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start(
        node: NodeId,
        operation: String,
        stream: OutputStream<'a, V>,
        size: Box<dyn Fn(&V) -> usize + 'a>,
        context: RunContext,
        hold_until_finished: bool,
        consumers: usize,
        run_producers: &RunProducers<'a, V>,
    ) -> Rc<RefCell<Self>> {
        let producer = Rc::new(RefCell::new(Self {
            stream: Some(stream),
            node,
            operation,
            size,
            context,
            hold_until_finished,
            consumers,
            run_producers: Rc::clone(run_producers),
            unread: BTreeMap::new(),
            next_reader: 0,
            batches_polled: 0,
            waiters: BTreeMap::new(),
            finished: false,
            failure: None,
        }));
        run_producers.borrow_mut().push(Rc::downgrade(&producer));
        producer
    }

    fn wake_all(&mut self) {
        for (_, waker) in std::mem::take(&mut self.waiters) {
            waker.wake();
        }
    }
    /// The end of the node's output, seen while polling its stream, which
    /// is dropped.
    fn finish(&mut self, failure: Option<Error>) {
        self.end(failure);
        self.stream = None;
    }
    /// Stop the run: every consumer gets `Cancelled` next, and the batches
    /// not yet read are released. The stream is kept, and dropped with the
    /// node's last input: the producer that saw the cancellation may be
    /// borrowed up the poll stack, and an input inside this stream, of
    /// another consumer of it, would borrow it again on drop. So state an
    /// operator keeps inside its stream (for example an accumulator's
    /// reserved bytes) is freed only when the caller drops the run's
    /// inputs, as callers do after `Cancelled`.
    fn cancel(&mut self) {
        if self.failure != Some(Error::Cancelled) {
            self.end(Some(Error::Cancelled));
        }
    }
    /// Every consumer gets `failure`, or the end, next. A failed held output
    /// is not read in part: every consumer gets only the error. A cancelled
    /// output, held or not, releases every batch not yet read.
    fn end(&mut self, failure: Option<Error>) {
        if (failure.is_some() && self.hold_until_finished) || failure == Some(Error::Cancelled) {
            self.unread.values_mut().for_each(VecDeque::clear);
        }
        self.failure = failure;
        self.finished = true;
        self.wake_all();
    }
}
pub struct Input<'a, V> {
    producer: Rc<RefCell<Producer<'a, V>>>,
    reader: u64,
    done: bool,
}
impl<'a, V> Input<'a, V> {
    pub(crate) fn subscribe(producer: Rc<RefCell<Producer<'a, V>>>) -> Self {
        let reader = {
            let mut state = producer.borrow_mut();
            let id = state.next_reader;
            state.next_reader += 1;
            state.unread.insert(id, VecDeque::new());
            id
        };
        Self {
            producer,
            reader,
            done: false,
        }
    }
}
impl<V> Drop for Input<'_, V> {
    fn drop(&mut self) {
        let mut state = self.producer.borrow_mut();
        state.unread.remove(&self.reader);
        state.waiters.remove(&self.reader);
        // A consumer may drop its input in `start`, before a later consumer
        // subscribes; the stream is kept for that one.
        if state.unread.is_empty() && state.next_reader as usize >= state.consumers {
            state.stream = None;
        }
    }
}
impl<V> Stream for Input<'_, V> {
    type Item = Result<SharedValue<V>, Error>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        let mut state = this.producer.borrow_mut();
        state.context.register(cx.waker());
        loop {
            if state.context.is_cancelled() && state.failure != Some(Error::Cancelled) {
                state.cancel();
                // The others; a producer being polled up the stack sees the
                // cancellation itself.
                let run_producers = Rc::clone(&state.run_producers);
                for producer in run_producers.borrow().iter().filter_map(Weak::upgrade) {
                    if let Ok(mut producer) = producer.try_borrow_mut() {
                        producer.cancel();
                    }
                }
            }
            if state.finished || !state.hold_until_finished {
                let unread = state
                    .unread
                    .get_mut(&this.reader)
                    .expect("subscribed reader");
                if let Some(value) = unread.pop_front() {
                    return Poll::Ready(Some(Ok(value)));
                }
            }
            if state.finished {
                this.done = true;
                state.unread.remove(&this.reader);
                return Poll::Ready(state.failure.clone().map(Err));
            }
            // Always-ready sources must still give cancellation and other roots a turn.
            if state.batches_polled >= 32 {
                state.batches_polled = 0;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let polled = state
                .stream
                .as_mut()
                .expect("unfinished producer")
                .as_mut()
                .poll_next(cx);
            match polled {
                Poll::Pending => {
                    // Any reader's progress wakes this one: the upstream
                    // wakes only the reader that polled it last.
                    state.waiters.insert(this.reader, cx.waker().clone());
                    return Poll::Pending;
                }
                Poll::Ready(Some(Ok(value))) => {
                    state.batches_polled += 1;
                    match state.context.reserve((state.size)(&value)) {
                        Ok(reservation) => {
                            let value = SharedValue {
                                value: Arc::new(value),
                                _reservation: Rc::new(reservation),
                            };
                            for unread in state.unread.values_mut() {
                                unread.push_back(value.clone());
                            }
                            // A held output is read only once it has
                            // finished, which wakes every reader.
                            if !state.hold_until_finished {
                                state.wake_all();
                            }
                        }
                        Err(error) => state.finish(Some(error)),
                    }
                }
                Poll::Ready(result) => {
                    let error = result.and_then(Result::err).map(|source| match source {
                        Error::AtNode { .. } | Error::Cancelled | Error::MemoryLimit => source,
                        source => Error::AtNode {
                            node: state.node,
                            operation: state.operation.clone(),
                            source: Box::new(source),
                        },
                    });
                    state.finish(error);
                }
            }
        }
    }
}

mod cooperative;
pub(crate) use cooperative::Cooperative;
