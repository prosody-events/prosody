//! The removal of a finished timer from the deferred queue.

use std::sync::Arc;

use tracing::{error, warn};

use super::super::replacement::Replacement;
use super::super::store::TimerDeferStore;
use super::TimerDeferHandler;
use crate::Key;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::decider::DeferralDecider;

/// The queue entry of a deferred timer whose reload succeeded. It waits for
/// the commit of the reload.
///
/// **Invariant:** the queue keeps the entry of a successful reload until the
/// source of that reload commits. Only a successful reload makes a
/// `Completion`, and only `after_commit` spends it. An attempt that ends
/// without a commit drops it, and the entry runs again.
#[derive(Debug)]
pub struct Completion {
    key: Key,
    /// The reloaded time, and the timer that the reload scheduled there.
    replacement: Arc<Replacement>,
}

impl Completion {
    /// The entry at the time of `replacement` in the queue of `key`.
    pub(super) fn new(key: Key, replacement: Arc<Replacement>) -> Self {
        Self { key, replacement }
    }

    /// Removes the timer from the queue after its source committed, and then
    /// schedules its replacement. Each step makes one attempt. After a failed
    /// removal, the retry timer fires again, and the dedup filter skips the
    /// timer. The replacement then takes its row.
    pub(super) async fn finish<T, S, D, C>(self, handler: &TimerDeferHandler<T, S, D>, context: &C)
    where
        T: FallibleHandler,
        S: TimerDeferStore,
        D: DeferralDecider,
        C: EventContext<Payload = T::Payload>,
    {
        let Self { key, replacement } = self;
        let time = replacement.time();
        if let Err(error) = handler.dequeue(context, &key, time).await {
            warn!(
                key = %key,
                original_time = %time,
                topic = %handler.topic,
                partition = handler.partition,
                "Prosody cannot remove a completed deferred timer from its queue: {error:#}. \
                 The retry timer fires again, the dedup filter skips the timer, and Prosody \
                 removes it then."
            );
        }

        if let Err(error) = replacement.apply(context, &handler.store, &key).await {
            error!(
                key = %key,
                time = %time,
                topic = %handler.topic,
                partition = handler.partition,
                "Prosody cannot schedule the timer that a deferred timer scheduled at its own \
                 time: {error:#}. Prosody discards this timer. Schedule it again for this key \
                 and time."
            );
        }
    }
}
