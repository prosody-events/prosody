//! Manages and processes messages keyed by hash values.
//!
//! This module implements a concurrent processing system that ensures messages
//! with the same key are processed in order while allowing concurrent
//! processing of messages with different keys.
//!
//! The key features of this module include:
//!
//! - Processing messages with the same key sequentially to maintain order
//! - Processing messages with different keys concurrently to maximize
//!   throughput
//! - Graceful shutdown with timeout for in-flight operations
//! - Heartbeat monitoring to detect stalled processing

use std::collections::VecDeque;
use std::collections::hash_map::Entry;
use std::fmt::Debug;
use std::future::Future;
use std::hash::Hash;

use crate::consumer::Keyed;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::util::WithValue;
use crate::heartbeat::Heartbeat;
use ahash::RandomState;
use futures::stream::FuturesUnordered;
use futures::{Stream, StreamExt, pin_mut};
use nohash_hasher::{IntMap, IntSet};
use tokio::select;
use tokio::sync::watch;
use tokio::task::coop::{Coop, cooperative};
use tracing::warn;
use tracing::{debug, instrument};

mod gather;
#[cfg(test)]
mod test;

pub(crate) use gather::{Gather, Rest, Run, Runs, Singles, Unit};

/// A hash value used for keying messages.
type HashValue = u64;

/// How a message reached its handler: at once, or after it waited in its
/// key's queue.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Arrival {
    /// The key was free when the message arrived.
    Free,
    /// The message waited in its key's queue.
    Queued,
}

/// Manages and processes messages by key, ensuring sequential processing within
/// each key.
///
/// This manager maintains message ordering guarantees for each unique key while
/// allowing concurrent processing across different keys. It tracks which keys
/// are currently being processed, manages queues of pending messages for each
/// key, and schedules message processing tasks.
///
/// # Key Features
///
/// - Preserves message order within each key
/// - Enables concurrent processing across different keys
/// - Provides graceful shutdown with timeout for in-flight operations
///
/// # Backpressure
///
/// `KeyManager` does **not** apply any backpressure of its own. It will
/// accept messages from the input stream as fast as they arrive, queuing them
/// internally without bound. The input stream must be backpressured externally
/// to prevent unbounded memory growth. In the standard wiring, the partition
/// reader provides it: a record enters the stream only with one of the
/// consumer's in-flight permits, and it holds the permit until it completes.
///
/// # Units
///
/// `G` decides the unit of work that a key takes when it becomes free with a
/// backlog: one message under [`Singles`], or a run under [`Runs`]. A message
/// that finds its key free is always a unit of one.
pub(crate) struct KeyManager<M, G, F, Fut>
where
    Fut: Future,
{
    /// How a free key takes its next unit from its queue.
    gather: G,

    /// Function that processes a unit and returns a future.
    process: F,

    /// Currently executing futures with their associated hash values
    executing: FuturesUnordered<Coop<WithValue<HashValue, Fut>>>,

    /// Set of keys that are currently being processed
    busy: IntSet<HashValue>,

    /// Queues of pending messages, indexed by key hash
    enqueued: IntMap<HashValue, VecDeque<M>>,

    /// Hash function state for computing key hashes
    hash_state: RandomState,
}

impl<M, G, F, Fut> KeyManager<M, G, F, Fut>
where
    G: Gather<M>,
    Fut: Future,
{
    /// Creates a new `KeyManager` that forms units with `gather` and
    /// processes them with `process`.
    pub(crate) fn new(gather: G, process: F) -> Self {
        Self {
            gather,
            process,
            executing: FuturesUnordered::default(),
            busy: IntSet::default(),
            enqueued: IntMap::default(),
            hash_state: RandomState::default(),
        }
    }

    /// Processes incoming messages from a stream until draining is signaled or
    /// the stream ends, then waits for in-flight tasks to complete.
    ///
    /// `shutdown_rx` signals [`ShutdownPhase`] transitions: the main loop
    /// exits at `Draining` and the drain loop exits at `Terminating`.
    ///
    /// The drain drops the input stream and the queued messages, which never
    /// start. So a drain holds only the resources of its in-flight tasks.
    pub(crate) async fn process_messages<S>(
        mut self,
        messages: S,
        heartbeat: Heartbeat,
        mut shutdown_rx: watch::Receiver<ShutdownPhase>,
    ) where
        S: Stream<Item = M>,
        M: Keyed + Debug,
        M::Key: Hash,
        G::Unit: Debug,
        F: FnMut(G::Unit, Arrival) -> Fut,
        Fut: Future,
    {
        let shutdown_rx = &mut shutdown_rx;

        // Main processing loop. Biased so the drain check always wins when
        // ready; other arms only fire while drain has not yet been signaled.
        // The input stream drops at the end of this block.
        {
            pin_mut!(messages);
            loop {
                heartbeat.beat();

                select! {
                    biased;

                    // Exit as soon as draining begins
                    _ = shutdown_rx.wait_for(|v| *v >= ShutdownPhase::Draining) => break,

                    // Process the next available message from the executing queue
                    Some(hash_value) = self.executing.next() => {
                        self.handle_completion(hash_value);
                    }

                    // Fetch and process the next message from the input stream
                    maybe_message = messages.next() => match maybe_message {
                        None => break, // Stream ended
                        Some(message) => self.dispatch_message(message),
                    },

                    // Ensure heartbeat is recorded even if nothing happens
                    () = heartbeat.next() => {}
                }
            }
        }
        self.enqueued.clear();

        // Drain in-flight tasks. The Terminating phase (sent after the full
        // shutdown_timeout) acts as the hard deadline; completing all tasks
        // naturally exits first via the None arm.
        loop {
            heartbeat.beat();

            select! {
                _ = shutdown_rx.wait_for(|v| *v >= ShutdownPhase::Terminating) => {
                    let count = self.executing.len();
                    warn!("shutdown timeout reached with {count} tasks in progress");
                    break;
                }

                // Exit when all in-flight tasks complete
                option = self.executing.next() => {
                    if option.is_none() {
                        break;
                    }
                }

                // Ensure heartbeat is recorded
                () = heartbeat.next() => {}
            }
        }
    }

    /// Dispatches a message for processing based on its key.
    ///
    /// Called only from the main loop while draining has not yet been
    /// signaled (biased select guarantees this).
    #[instrument(level = "debug", skip(self))]
    fn dispatch_message(&mut self, message: M)
    where
        M: Keyed + Debug,
        M::Key: Hash,
        G::Unit: Debug,
        F: FnMut(G::Unit, Arrival) -> Fut,
        Fut: Future,
    {
        let key = message.key();
        let hash_value = self.hash_state.hash_one(key);

        debug!(hash_value, "dispatching message");

        if self.busy.contains(&hash_value) {
            self.enqueue_message(message, hash_value);
        } else {
            self.process_unit(G::Unit::from(message), hash_value, Arrival::Free);
        }
    }

    /// Frees the key and starts its next unit, if its queue has one.
    ///
    /// Called only from the main loop while draining has not yet been
    /// signaled (biased select guarantees this).
    #[instrument(level = "debug", skip(self))]
    fn handle_completion(&mut self, hash_value: HashValue)
    where
        G::Unit: Debug,
        F: FnMut(G::Unit, Arrival) -> Fut,
    {
        debug!(hash_value, "handling completion");

        self.busy.remove(&hash_value);

        let Entry::Occupied(mut occupied) = self.enqueued.entry(hash_value) else {
            return;
        };

        let queue = occupied.get_mut();
        let Some(head) = queue.pop_front() else {
            occupied.remove();
            return;
        };
        let unit = self.gather.gather(head, queue);

        self.process_unit(unit, hash_value, Arrival::Queued);
    }

    /// Enqueues a message for a key that is currently busy.
    #[instrument(level = "debug", skip(self))]
    fn enqueue_message(&mut self, message: M, hash_value: HashValue)
    where
        M: Debug,
    {
        debug!(?message, hash_value, "enqueuing message");

        self.enqueued
            .entry(hash_value)
            .or_default()
            .push_back(message);
    }

    /// Starts processing a unit: one message, or a run of one key.
    ///
    /// Called only while draining has not yet been signaled — no drain check
    /// needed.
    #[instrument(level = "debug", skip(self))]
    fn process_unit(&mut self, unit: G::Unit, hash_value: HashValue, arrival: Arrival)
    where
        G::Unit: Debug,
        F: FnMut(G::Unit, Arrival) -> Fut,
    {
        debug!(?unit, hash_value, "processing unit");

        let future = cooperative(WithValue::new(hash_value, (self.process)(unit, arrival)));

        self.busy.insert(hash_value);
        self.executing.push(future);
    }
}
